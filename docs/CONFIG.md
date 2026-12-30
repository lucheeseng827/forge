# forge — configuration reference

Every knob, in one place. forge is configured **entirely by CLI flags** — there is no
config file, and the only environment variable the **default** binaries read is
`RUST_LOG` (an `--features object_store` build additionally reads cloud credentials
from the environment — see the table below).
Source of truth: the clap derives in
[`forge-cli/src/main.rs`](../forge-cli/src/main.rs) and
[`forge-agent/src/main.rs`](../forge-agent/src/main.rs); regenerate these tables when
those change.

- [Environment variables](#environment-variables)
- [`forge` CLI](#forge-cli) — `run` / `resume` / `status` / `audit` / `sweep` / `import` / `cost` / `verify` / `export` / `serve-batch`
- [`forge-agent` CLI](#forge-agent-cli) — `watch` / `run` / `serve`
- [Cargo features](#cargo-features)
- [Library defaults](#library-defaults-for-embedders-of-forge-core) (for embedders of `forge-core`)
- [State & data formats](#state--data-formats)

## Environment variables

| var | type | default | what it does | when to change |
|---|---|---|---|---|
| `RUST_LOG` | tracing `EnvFilter` | `info` | Log level/filter for both `forge` and `forge-agent` (e.g. `RUST_LOG=forge_core=debug`). | Debugging dispatch/lease behavior. |
| `AWS_*` / `GOOGLE_*` / `AZURE_*` | strings | — | **`--features object_store` builds only**, and only when `--out`/`--results` is a cloud URL: every env var with one of these three prefixes is forwarded to the object_store builders (its `from_env` conventions — credentials, region, endpoint). `file://`/`memory://` URLs get none forwarded. Source: `env_opts`/`scheme_env_opts` in `forge-store/src/object_store_backend.rs`. | Pointing `--out` at S3/GCS/Azure. |

| `FORGE_WORKER_API_KEY` | string | — | Optional bearer/API key for **hosted** worker endpoints (`--engine openai-api` → `Authorization: Bearer`; `--engine anthropic-api` → `x-api-key` + `anthropic-version`). Env-only by design — never a flag, never logged. Unset (the default) sends no auth headers at all. | Driving a hosted provider API instead of (or alongside) self-hosted engines. |
| `FORGE_WORKER_API_KEY_<WORKER_ID>` | string | — | Per-worker override of the above, for the worker with that id (id upper-cased, every non-alphanumeric byte → `_`, so `spill` reads `FORGE_WORKER_API_KEY_SPILL` and `gpu-1` reads `FORGE_WORKER_API_KEY_GPU_1`). Falls back to the global variable when unset. | A fleet spanning **two hosted providers** — one process-global key cannot be both an OpenAI key and an Anthropic key. Name the workers with `--workers 'name=engine:url'`. |

| `FORGE_API_KEY` | string | — | `forge serve-batch`'s bearer key, the same setting as `--api-key` (the flag wins when both are set). Prefer this form: a flag value sits in `/proc/<pid>/cmdline`, readable by anything that can list processes on the host. A set-but-blank value is a startup error, because an empty key would accept `Bearer ` with nothing after it. `--help` never prints the value. | Any `serve-batch` reachable from beyond loopback. |
| `FORGE_ON_COMPLETE` | URL or program | — | `forge serve-batch`'s `--on-complete` (the flag wins when both are set). `--help` never prints the value. | The URL is itself a secret, as a chat webhook's is. |
| `FORGE_COORDINATOR_TOKEN` | string | — | The shared token on the coordinator wire. `forge-agent serve` requires it on every route, and `forge-agent run` sends it. Env-only by design: there is no flag. Required for `serve` on any non-loopback bind (or pass `--insecure-no-auth`). A blank value is a startup error. | Every coordinator its agents reach over a network. Set the same value on the coordinator and every agent. |
| `FORGE_LOG_FORMAT` | `text` \| `json` | `text` | Log output format for `forge`. `json` emits one JSON object per line for a log shipper. Equivalent to the global `--log-format` flag, which wins when both are set; an unparseable value warns and falls back to `text` rather than refusing to start. Logs go to **stderr** — stdout carries a command's own output, so `--json` payloads stay pipeable. | A deployment shipping logs to Loki/CloudWatch/Datadog. Set it once in the Deployment rather than on every command. |
| `FORGE_GIT_SHA` | string | — | **Build-time only** (`--build-arg`/`cargo` env at compile time, not read at runtime). Stamps the commit into the startup log line, `forge --version` and `/v1/health`. Deliberately absent rather than guessed when a build does not supply one: a release container has no `.git`, so a `build.rs` that shelled out to git would bake in `unknown` or a stale sha from someone's laptop, and a wrong sha sends someone diffing the wrong commit. | Always, in a release build: `docker build --build-arg FORGE_GIT_SHA="$(git rev-parse --short HEAD)" .` |

That is the whole list. The default binary deliberately reads no env var but
`RUST_LOG`, `FORGE_LOG_FORMAT`, the opt-in `FORGE_WORKER_API_KEY`, and the server
secrets (`FORGE_API_KEY` and `FORGE_ON_COMPLETE` for `serve-batch`,
`FORGE_COORDINATOR_TOKEN` for `forge-agent`). With the worker key unset it sends **no** auth headers to workers (see
[OPERATIONS §security](./OPERATIONS.md#security-posture)).

## `forge` CLI

Source: `Cli`/`Cmd` + the per-subcommand `*Args` structs in
[`forge-cli/src/main.rs`](../forge-cli/src/main.rs).

### Global flags (accepted on every subcommand)

| flag | type | default | what it does | when to change |
|---|---|---|---|---|
| `--log-format` | `text` \| `json` | `text` | Log output format. `json` is one object per line, flattened, for a log shipper. Overrides `FORGE_LOG_FORMAT`. Diagnostics go to stderr in both formats; stdout is the command's own output. | Piping logs to a shipper. Prefer the env var in a deployment so it is set once. |

### Worker/dispatch flags (shared by `run` and `resume`)

Source: `struct WorkerArgs`.

| flag | type | default | what it does | when to change |
|---|---|---|---|---|
| `--workers` | comma-separated `[name=][engine:]url[;option…]` entries | **required** | The BYO OpenAI-compatible endpoints to fan out across. A bare URL uses the fleet-wide `--engine` and is auto-named `w0`, `w1`, … in order (unchanged from before). An `engine:` prefix overrides the hint **for that worker only**, so one run can span vLLM, SGLang and a hosted API. A `name=` prefix sets the worker id, which appears in every result line and selects that worker's key via `FORGE_WORKER_API_KEY_<NAME>`. The engine prefix is unambiguous because it is accepted only when it names a known engine — `http` is not one, so `http://gpu1:8000` stays a plain URL. A URL may end in `/v1`, as OpenAI clients write it, or not. Example: `--workers 'http://gpu1:8000,sglang:http://gpu2:8000,spill=openai-api:https://api.openai.com/v1'`. Options after the URL say where a worker is, that it is a reserve, and what it may be sent in a day: see [Where the work goes](#where-the-work-goes-zones-a-reserve-and-daily-budgets). | Always set. Use the prefixes when the fleet is heterogeneous — notably to spill onto a hosted endpoint when spot capacity disappears. |
| `--engine` | `vllm` \| `sglang` \| `llamacpp` \| `router` \| `openai-api` \| `anthropic-api` | `vllm` | Engine hint — affects the health-probe/load-metric shape and (for the two hosted hints) the auth-header style, never the per-item wire contract. Self-hosted hints read a queue-depth metric (vLLM `/metrics`, SGLang `/v1/loads`, from 0.5.8, llama.cpp `/slots`; `router` reads none); hosted hints skip the probe (no `/health` route to ask) and authenticate with `FORGE_WORKER_API_KEY`. | Match your engine so load-aware dispatch has a metric; `router` for a self-balancing front; the `*-api` hints for hosted provider endpoints. |
| `--endpoint` | `chat` \| `completions` \| `embeddings` \| `messages` | `chat` | Default endpoint for items whose `url` is empty; also the fallback kind for `--require` validation. Items with their own `url` override it per line (`/v1/messages` items validate + meter in the Anthropic Messages shape). | Embedding, legacy-completions, or Anthropic-Messages batches. |
| `--concurrency` | usize ≥ 1 \| `auto` | `256` (`resume`: the recorded value) | `auto` finds each engine's limit from its own queue: see [Sharing an engine](#finding-an-engines-limit-and-sharing-it). A number is the per-worker in-flight cap = the **ceiling** of the AIMD adaptive limiter (`0` is taken as `1`). Set it to the engine's own knob (vLLM `--max-num-seqs`, SGLang `--max-running-requests`, llama-server `--parallel`). `run` records it in the checkpoint; a bare `resume` reuses the recorded value (an explicit flag overrides, with a warning on divergence), so a resume can never silently restart AIMD at a ceiling the fleet was not configured for. | A number has to match the engine; too high risks engine OOM (AIMD backs off but starts at the ceiling). |
| `--lease-secs` | u64 (seconds) | `300` | Visibility-timeout **floor**: how long a leased item stays invisible before the reaper re-queues it. | Lower for fast items (quicker crash recovery); raise if items legitimately run long. |
| `--lease-max-secs` | u64 (seconds) | `1800` | **Cap** on the adaptive lease TTL. The effective TTL grows from `--lease-secs` toward this as the run observes real item latency (2× peak observed latency, clamped). Values below `--lease-secs` are treated as `--lease-secs`. | Bound how long a dead worker's items stay stuck leased. |
| `--ready-grace-secs` | u64 (seconds) | `60` | How long to wait for ≥1 worker to pass its health probe before erroring out (`no worker became ready within …`). | Slow-booting engines (model load can take minutes). |
| `--zone` | zone names, comma-separated | *(none: anywhere)* | Send work only to workers whose entry says `;zone=` one of these. `resume` keeps to the zones of the `run` without being told. On `serve-batch`, the zones of a batch that names none. See [Where the work goes](#where-the-work-goes-zones-a-reserve-and-daily-budgets). | Prompts that must not leave a place. |
| `--probe-secs` | u64 | `5` | Seconds between health and load probes of every worker **while the run works**. This is how soon a worker that came back is given work again, and how fresh the queue depth behind load-aware dispatch is. A worker that dies does not wait for it: the first request to fail against it takes it out of the pool. `0` probes only at the start and when no worker is ready. |
| `--yield` | bool flag | off | Shares the engines with other traffic. While an engine has requests that are not forge's, forge keeps only `--yield-floor` of its own there, and grows back once they are gone. See [below](#finding-an-engines-limit-and-sharing-it). **Not taken over by `resume`**, which warns if the run had it: give it again. | GPUs that also serve people. |
| `--yield-floor` | u32 ≥ 1 | `1` | Requests forge keeps in an engine it is giving way on. Needs `--yield`. | Raise it if the batch must keep a minimum pace. |
| `--engine-priority` | i32 ≥ 1 | *(none)* | Puts this `priority` on each request to a **vLLM** engine, unless the item has its own. vLLM runs lower numbers first and everyone else's are 0, so forge's wait. The engine must be started with `--scheduling-policy priority`. If it refuses the field, forge sends that item again without it, says so once and stops adding it; no item is lost. Not taken over by `resume`, like `--yield`. | With `--yield`, to cover the time before a probe notices a visitor. |
| `--max-attempts` | u32 ≥ 1 | `5` | Attempts per item before dead-lettering (1 = no retry). Bounds two things: tries on one worker within a lease, and leases lost to workers that **died** under the item. The second reads `gave up after N lease(s)…` in the dead-letter file. `0` is rejected by clap. | Lower for expensive items; raise for flaky networks. |
| `--require` | `any` \| `nonempty` \| `json` | `any` | Content check on every 2xx body. A failing body is a **soft failure**: retried like a 5xx, then dead-lettered with `validation failed: …` — never silently emitted. `json` requires the model's output text to parse as JSON (embeddings degrade to `nonempty`). Applied per *item* endpoint. | Structured-output jobs. |
| `--no-load-aware` | bool flag | off | Forces flat round-robin dispatch. Load-aware bias (fill the least-loaded engine first, from the cached probe-time queue-depth metric) is on by default and is a true no-op when no engine exposes a metric. | Debugging, or when the engine metric is misleading. |

#### Finding an engine's limit, and sharing it

Both work from the queue the engine reports about itself, which forge reads every
`--probe-secs`. Both are off unless you ask for them.

```sh
forge run … --workers http://gpu1:8000 --concurrency auto --yield
```

**`--concurrency auto`** starts at 8 requests per worker and doubles while the engine
queues nothing. When a queue forms, it settles at what the engine was running, and now and
then tries a little more. It never goes above 1024 per worker, so mind `ulimit -n` with a
large fleet.

**`--yield`** compares what the engine holds with what forge put there. Anything more is
someone else's.

| Engine | `auto` | `--yield` |
|---|---|---|
| vLLM, SGLang (0.5.8 or later) | yes | yes |
| llama.cpp | goes to its slot count (`--parallel`) | yes, with 2 slots or more: one is left free |
| `router`, hosted APIs | no: 256, with a warning | no: refused if no worker can do it, else a warning |

What to expect:

- **Reaction time is `--probe-secs`.** A visit shorter than that can go unnoticed. Lower it
  to 1 or 2 on an engine that people are waiting on.
- **Requests already in the engine are finished**, not cancelled, so long generations take
  a while to clear.
- **Use the two together.** With a fixed cap above the engine's limit, forge's own queue is
  in front of the first visitor until the next probe.
- **An engine that stops answering its queue route** is taken to be busy under `--yield`:
  after two probes, or at once if it leaves `/health` unanswered too. Under `auto` it keeps
  its last window (256 if it never answered).
- **Two forge processes that both yield on one engine give way to each other.** Submit both
  jobs to one `forge serve-batch` instead.
- An item that asks for beam search is counted as one sequence, so `--yield` takes the rest
  for other traffic.
- **List each engine once.** Two `--workers` entries for one URL would take each other for
  other traffic, so they are refused with either flag.
- `--probe-secs 0` turns off what both depend on, so it is refused with either.
- They belong to `run`, `resume` and `serve-batch`. `forge-agent` has neither.

Both have been measured against a simulated engine only, not yet against a real GPU.

#### Where the work goes: zones, a reserve and daily budgets

An entry of `--workers` can say more about its endpoint. Options follow the URL, each after
a `;`, so quote the list in a shell:

```bash
forge run … --zone eu --finish-within 8h --workers '
http://gpu1:8000;zone=eu,
http://gpu2:8000;zone=eu,
cloud=openai-api:https://eu.api.example/v1;zone=eu;reserve;daily-tokens=5M'
```

| option | what it does |
|---|---|
| `zone=NAME` | Says where the endpoint is, in a word of your own: `eu`, `site-2`, `on-prem`. |
| `reserve` | It is given only what the other workers will not finish in time. |
| `daily-requests=N` | It is sent at most this many requests a day, retries included. |
| `daily-tokens=N` | It is sent nothing more that day once its answers have used this many tokens. |

`N` can end in `k`, `M` or `G`. An option that forge does not know is an error (exit code
`3`), because a misspelled `zone` would send your data anywhere. `forge fleet` shows what
each entry says.

**Zones.** With `--zone eu`, only workers that say `;zone=eu` are given anything.

- A worker that does not say where it is gets nothing: it could be anywhere. A zone that no
  worker is in is an error.
- **It holds when things go wrong.** If every worker in the zone is down, the job waits and
  then stops with its items pending, whatever is idle elsewhere.
- **A bare `forge resume` keeps to the zones of the run**, which the checkpoint remembers.
  Another `--zone` on `resume` replaces them, with a warning. A `forge rebuild` cannot know
  them: give it `--zone` too.
- Each result says where it was answered (`"zone": "eu"`), so you can show it afterwards. The
  Parquet output has only the `worker_id`.
- **The names are yours, and so is what they mean.** forge does not check where an endpoint
  really runs, or what happens to a request behind a gateway. What forge itself writes is on
  the machine it runs on and where `--out` says, so run it in the zone as well.

**A reserve** is for capacity that costs more: a hosted API behind your own GPUs. Say when
the job is due with `--finish-within` (`90m`, `8h`, `2d`). In `serve-batch` that is the
batch's `completion_window`.

- forge watches how fast the other workers go, and gives the reserve the items that they
  will not have finished by then, with a tenth to spare. If they are fast enough it is
  given nothing.
- **It watches first**, for a tenth of the time there is: at least a minute (or a quarter
  of the time, if that is less), and an hour at most. If the other workers are all down it
  waits that long too.
- Nothing stops when the time has passed. The reserve is then given whatever is left.
- The deadline is kept in the checkpoint, so `forge resume` needs no `--finish-within`. One
  that is given there replaces it. The same `forge run` started again, as Kubernetes does
  with a Job, does not: once there are items in the checkpoint, the job is due when it was.
- An item goes to a worker that serves its `model`. If only a reserve does, the reserve gets
  it at once, and that includes a model your own engines call by another name: start them
  with the same `--served-model-name`.
- `run` and `resume` refuse a reserve without a deadline, and one with `--probe-secs 0`. If
  every worker is a reserve, they are ordinary workers.

**Daily budgets.** A day begins at 00:00 UTC.

- When a budget is spent, the worker is out of the pool until the next day. Its items go to
  the others. If there are no others, `run` stops after `--ready-grace-secs` with exit code
  `1` and says so: `resume` it the next day. `serve-batch` waits, and goes on by itself.
- **Requests are counted when they are sent**, so the limit is exact. **Tokens are known only
  when the answer is there**, so what is in flight at that moment goes over the limit. Lower
  the `--concurrency` for a tighter one.
- What was spent is kept beside the checkpoint (`<checkpoint>.budgets.json`) or in the data
  dir (`budgets.json`), so a restart does not begin the day again. A crash can forget the
  last second. If the file cannot be read, forge refuses to start. If it cannot be saved, the
  log says so and the work goes on.
- It counts what **this** job or server sent, by worker name and URL. Two jobs that use the
  same endpoint have a budget each: give them to one `serve-batch` to share it.
- It is a limit on what forge sends and not on your bill. Set a limit at the provider too.

`forge-agent` has none of these.

### `forge run`

| flag | type | default | what it does |
|---|---|---|---|
| `--input` | path **or object-store URL** | **required** | Input JSONL (OpenAI Batch contract, one request per line keyed by `custom_id`). Malformed lines go to the reject sidecar (`<out>.reject.jsonl`, or `<checkpoint>.reject.jsonl` when `--out` is an object-store URL), never abort the job. A `scheme://` URL (`s3://`/`gs://`/`az://`/`file://`, **needs `--features object_store`** — the default binary fails fast, before ingest) is **streamed**, never staged to local disk, so a 50M-line input needs no PVC; resume reads a ranged GET from the recorded checkpoint offset, and an offset past the object's end (a replaced/truncated input) rewinds and rescans rather than silently ingesting nothing. Cannot be combined with `--prefix-bucket`, which is a local reordering pass over a seekable file and is refused rather than ignored. Source: `ingest_any` in `forge-cli/src/main.rs`, `open_input_stream` in `forge-store/src/object_store_backend.rs`. |
| `--out` | path **or object-store URL** | **required** | Local path: results JSONL (keyed by `custom_id`, order **not** guaranteed), dead-letters to `<out>.dead.jsonl`. `scheme://` URL (`s3://`/`gs://`/`az://`/`file://`/`memory://`, **needs `--features object_store`** — the default binary fails fast, before ingest): each terminal result is its own object under `<url>/results/<job>/done\|dead/<custom_id>.json`, where `<job>` is the sanitized checkpoint file stem (so distinct runs sharing one `--out` root need distinct checkpoint stems). Either way the value is recorded in the checkpoint so `resume` reuses it. Source: `cmd_run`/`is_object_url`/`object_job_id` in `forge-cli/src/main.rs`. |
| `--checkpoint` | path | **required** | The SQLite queue/state DB (see [State & data formats](#state--data-formats)). Created if absent. |
| `--prefix-bucket` | bool flag | off | Reorder the input by shared prompt prefix `(model, system-prompt)` before hydrating, so prefix-similar items are contiguous and the engine's automatic prefix cache (vLLM/SGLang) stays hot across a run of them. Bounded-RAM preprocessing pass (256 temp buckets beside the checkpoint, concatenated in order; only the bucket writers are open, never the corpus). Opt-in; measured ~50% wall-clock elsewhere on prefix-heavy corpora (Daft; vLLM #24320). Source: `forge_shard::bucket::bucket_jsonl`. |
| `--finish-within` | `90m`, `8h`, `2d` | *(none)* | When the job is due, from now. Used by [workers with `;reserve`](#where-the-work-goes-zones-a-reserve-and-daily-budgets). |
| *(worker flags)* | | | All of [Worker/dispatch flags](#workerdispatch-flags-shared-by-run-and-resume). |

### `forge resume`

| flag | type | default | what it does |
|---|---|---|---|
| `--checkpoint` | path | **required** | The checkpoint of the interrupted run. |
| `--concurrency` | usize ≥ 1 \| `auto` | recorded value (`auto` included) | Optional. `resume` reuses the per-worker concurrency the original `run` recorded in the checkpoint; an explicit flag overrides it (warned when diverging). Checkpoints from older builds have no recorded value — pass the flag, or the 256 default is used with a loud warning. |
| `--out` | path | recorded path | Optional. `resume` normally reuses the output path (or object-store URL) the original `run` recorded; a diverging `--out` is **ignored with a warning**. Only needed for old checkpoints that predate recorded job metadata (otherwise resume errors with `checkpoint has no recorded output path`). Resuming a run whose recorded `--out` is an object-store URL needs an `object_store` build, same as `run`. |
| `--finish-within` | `90m`, `8h`, `2d` | recorded deadline | Optional. When the job is due, from now, instead of when the run was told. |
| *(worker flags)* | | | Same as `run` — the fleet may differ from the original run's. `--zone` is remembered. |

### `forge rebuild`

Recovery for a **lost checkpoint**: hydrate a fresh one from the input, then mark
terminal every id the result store already holds — successes `done`, dead-letters
`dead_letter` — so the `forge resume` that follows runs only what is genuinely
missing. Contacts no worker and issues no inference; the store is read-only.

| flag | type | default | what it does |
|---|---|---|---|
| `--input` | path **or object-store URL** | **required** | The forge-native input the lost run was hydrated from. This is the **id universe**: a result whose `custom_id` is not in it is counted as `not_in_input` and *no row is invented for it* (an invented row would have no request body to re-run). A non-zero count is almost always the wrong input file, or two jobs sharing one result prefix. |
| `--out` | path **or object-store URL** | **required** | Where the lost run's results went. Local path: `<out>` is read as the `done` leg and `<out>.dead.jsonl` as the `dead` leg. Object-store URL: the `done/` and `dead/` prefixes are **listed** (one LIST per ~1000 keys, no GETs, no result bodies read), because the O(emitted) `_manifest/` prefix drops the same marker for both kinds and so cannot tell them apart. |
| `--checkpoint` | path | **required** | The checkpoint to build. **Must not already exist** — a rebuild into a live checkpoint would be deciding the fate of rows a running coordinator holds leases on, and into a finished one would re-derive state that is already authoritative. Either way it exits `3` (Usage), stating what the existing file holds. With an object-store `--out` the file **stem must match the existing job prefix** (`results/<job>/`), because the job id is derived from it: a rebuild into `rebuilt.db` would send the resume's results to `results/rebuilt/` and leave the job split across two prefixes. Refused with the name to use, before anything is written. |
| `--batch` | u64 ≥ 1 | `10000` | Ids settled per transaction, and the only memory knob: a page of ids is the peak working set, so the default recovers a 50M-item run in a few MB. `0` is rejected by clap. |
| `--concurrency` | usize ≥ 1 \| `auto` | `256` | Recorded for the later bare `resume`, exactly as `run` records it. |
| `--zone` | zone names, comma-separated | *(none)* | The zones the lost run was kept to, recorded for the later bare `resume`. Nothing that survived says what they were. |
| `--json` | bool flag | off | One machine-readable JSON line (`lines_read/hydrated/rejected/recovered_done/recovered_dead/already_terminal/not_in_input/store_records_unreadable/pending/done/dead/total`). |

Malformed input lines go to `<checkpoint>.reject.jsonl` — beside the checkpoint, not
the results, which is where `run` puts it. The results file already carries the lost
run's reject sidecar and the sink appends, so writing there would interleave a second
copy of the same rejected lines into a file an operator repairs by hand. If that
sidecar path would land *on* a results file this rebuild has to read (`--out
x.reject.jsonl` with `--checkpoint x`), the run is refused with exit `3` before
anything is created, rather than appending into the file it is reading.

**The checkpoint is published whole or not at all.** The rebuild builds into a
`<checkpoint>.rebuilding` scratch file, and only after every result page has settled
does it publish: a `VACUUM INTO` snapshot to `<checkpoint>.rebuilding.publish` (not to
the target — an interrupted `VACUUM INTO` can leave an incomplete file), an fsync,
the reject sidecar moved into place, and last a **hard link** of the snapshot to the
target. The link is the commit point: atomic, it refuses an existing destination
(which `rename` would replace), and nothing that can fail comes after it. On a
filesystem without hard links nothing is published: a rename could replace a file
another process wrote in the gap, so the rebuild exits non-zero, keeps the finished
snapshot and its claim, and says where the snapshot is — move it to the checkpoint
path yourself, then delete `<checkpoint>.rebuilding`. A partly
settled checkpoint would be worse than none — it holds every hydrated row but only
some of the terminal ones, so a later rebuild refuses it while a `resume` of it would
re-run items whose results are already in the store, which is the double bill this
command exists to prevent. Any failure removes the scratch file; after a SIGKILL it
survives, and because it is created exclusively (one atomic `create_new`, which is
also what stops two concurrent rebuilds mixing rows into one checkpoint) the next
attempt is refused with exit `3` until it is deleted. The refusal names every
`<checkpoint>.rebuilding*` file present, and a rebuild never deletes one it did not
create (a file there may be something an operator kept), so the operator removes them.

Exit codes follow the `verify` contract: `2` (Incomplete) when work remains, which is
the *expected* outcome and says `resume` is the next step; `4` when everything is
terminal but some dead-lettered; `0` when the lost run had in fact finished. `3`
(Usage) covers every pre-write refusal: an existing checkpoint, a scratch file left by
an interrupted rebuild, a `-wal` or `-shm` left at the target by the lost checkpoint
(SQLite would replay it into the rebuilt file, so it is named, never deleted), an
`--input` (a `file://` URL included) or results path that is one of the rebuild's own
working files (the claim, its SQLite journal, the publish temp, a reject sidecar), results
that are the input file (by name or hard link), an object-store base holding no run or
several, an object-store job-id mismatch, and **results that hold nothing to recover** — a
`--out` that does not exist, that exists but yields no terminal record at all (a
zero-byte file, only blank or unparseable lines, a prefix of nothing but strays), or
whose records match no `custom_id` in `--input` (the wrong input, or another job's
results). That last case is checked after settling but before anything is published,
so the checkpoint path is still left as it was. It is refused rather than reported, because a rebuild that recovers nothing is indistinguishable from a
fresh `run`: the operator would pay the whole bill believing they had avoided it. A
dead-letter-only result set is *not* nothing and rebuilds normally.

Recovered rows keep the original attempt count and dead-letter reason **when the
store records them** — the JSONL legs do, since the lines are already being read; an
object-store listing does not, so those rows keep their own `attempts` rather than
claiming the work cost zero, and a reasonless dead row gets a stated placeholder
rather than a `NULL` that `failure_breakdown` would read as the empty string. A row
that is already terminal is never rewritten, so re-running a rebuild into a fresh
path is idempotent.

Unreadable store records are skipped and **counted** in
`store_records_unreadable`, and their items stay pending — erring toward re-running
one item rather than losing millions of good records to one bad line. What counts as
unreadable differs by backend, and the difference matters:

- **Local JSONL.** Every line is read, so a line that is not valid UTF-8 (a write torn
  mid-character by a SIGKILL), not valid JSON, or carrying no `custom_id` is detected,
  counted, and left pending to re-run.
- **Object store.** Only **keys** are listed; no result body is ever fetched, because
  one GET per id would cost more than the run it is recovering. So a key that is not
  `done/<id>.json` or `dead/<id>.json` — a stray upload, a directory marker, anything
  nested deeper — is counted and skipped, but a **malformed body under a well-formed
  key is not detected**: that id settles by its key's prefix — `done` under `done/`,
  `dead` under `dead/`, so a dead letter is never mistaken for a success — and the
  count stays at zero. The one malformed body the listing *can* see is an empty one:
  its size comes with the key, so a zero-byte object is counted as unreadable and its
  item re-runs (and the re-run replaces the empty object). A rebuild
  over object-store results therefore attests that a result object *exists* per id,
  not that it parses. If that distinction matters for a given run, read the results
  back (`forge export`) rather than trusting the unreadable count.
Source: `forge-cli/src/main.rs` `cmd_rebuild`, `forge-queue/src/sqlite.rs` `settle`,
`forge-store` `JsonlTerminalReader` / `ObjTerminalReader`.

### `forge fleet`

Look at the endpoints before a run spends anything on them. It asks each one for its
health, its model list and its queue depth, and sends **no inference**.

| flag | type | default | what it does |
|---|---|---|---|
| `--workers` | as for `run` | **required** | The same entries you will give `run`. |
| `--engine` | as for `run` | `vllm` | The engine behind entries that do not name one. |
| `--concurrency` | usize ≥ 1 \| `auto` | `256` | The per-worker cap the run would be given. |
| `--json` | bool flag | off | One JSON object: `usable`, `total`, `window`, `warnings` and `workers`, which has for each `worker_id`, `url`, `usable`, `problem`, `declared`, `engine`, `models`, `queue_depth`, `window`, `zone`, `reserve`, `daily_requests`, `daily_tokens`, `warnings`. |

```text
$ forge fleet --concurrency 64 --workers http://gpu1:8000,http://gpu2:8000,http://gpu3:8000
WORKER  STATE     ENGINE  WAITING  WINDOW  MODEL
w0      ok        vllm    0        64      llama-3.1-8b
    http://gpu1:8000
w1      ok        sglang  -        64      llama-3.1-8b
    http://gpu2:8000
    ! it is sglang, not vllm, so its queue depth cannot be read: write `sglang:http://gpu2:8000`
w2      UNUSABLE  vllm?   -        -       -
    http://gpu3:8000
    ! Connection refused (os error 111)

2 of 3 usable. A run would start with up to 128 requests in flight.
```

Exits `0` when every endpoint can be used and `1` when any cannot, so
`forge fleet … && forge run …` starts nothing on a fleet with a hole in it. (`run` itself
starts as soon as **one** worker is ready.) Warnings do not change the exit code:

- **The engine is not the one declared.** It still works, but its queue depth cannot be
  read, so it is given work in turn rather than by load. An `ENGINE` with a `?` is what
  was declared, for an endpoint that does not say.
- **No model is served by every worker.** Each is then given only the items that name a
  model it lists (see [Different models in one fleet](#different-models-in-one-fleet)).
  Right for a fleet of different models. For one model under several names it leaves
  engines idle: start them with the same `--served-model-name`.
- **The same endpoint is listed twice**, which doubles the cap you set for it.

It catches a key problem that a run finds only by failing: an engine started with
`--api-key` still answers `/health`, so it looks ready, and then refuses every item.

#### Different models in one fleet

`run`, `resume` and `serve-batch` read `/v1/models` from every worker when they probe it,
and give an item to a worker that lists the `model` it names. One input file can so name a
chat model and an embedding model that run on different GPUs.

| the item's `model` | goes to |
|---|---|
| is listed by some worker | a worker that lists it, or one that has no list. While those are all down the item stays pending, and `forge status` shows `waiting_for_a_worker[…]` |
| is listed by no worker | any worker that may run it anyway: SGLang and llama.cpp take every name, and a gateway may know more names than it lists. If they are all vLLM, which refuses it, the item fails with vLLM's 404 |
| is missing or empty | any worker |

- When only waiting items are left, the run gives up after `--ready-grace-secs` with exit
  code `1`. They are still pending: `forge resume` once the worker is back.
- A worker that serves several models takes first those that the fewest other workers serve.
- Names are compared exactly. A worker that lists none of the names in the job is given
  nothing, and the log says so (`worker is given nothing`).
- LoRA adapters that vLLM has loaded are in its list, so an item can name one.
- A worker with no `/v1/models` is given any item, as before. A hosted API is asked until
  it gives a list, and then not again.
- The model is not looked at by `forge-agent`, which takes whatever the coordinator has
  next, nor by the `redb` queue backend.

### `forge status`

| flag | type | default | what it does |
|---|---|---|---|
| `--checkpoint` | path | **required** | Which run to report on. |
| `--json` | bool flag | off | One machine-readable JSON line (`pending/leased/done/dead/total/success_rate/items_per_sec/eta_secs/waiting_models/retried/attempts_histogram/failure_reasons`). |
| `--prometheus` | bool flag | off | Prometheus text-exposition metrics (`forge_items`, `forge_failures`, `forge_retried`, `forge_success_rate`, `forge_items_per_second`, `forge_eta_seconds`) for a textfile collector / scrape. Takes precedence over `--json`. |

While a run is working on the checkpoint, `status` also says how fast it is going and how
much longer it needs: `items_per_sec=17.6 eta=2h14m`. The speed is that of the last five
minutes at most, so it follows a GPU that joins or dies. Both are left out (`null` in
JSON) when nothing is running, in a run's first seconds, and when nothing has finished
lately. The ETA assumes the rest of the items are like the recent ones.

`waiting_for_a_worker[m]` (`waiting_models` in JSON) names the models of pending items that
no worker could take when the latest run last looked, because the workers that serve them
were down.

### `forge audit`

| flag | type | default | what it does |
|---|---|---|---|
| `--checkpoint` | path | **required** | Which run to audit. |
| `--json` | bool flag | off | One machine-readable JSON line (`pending/live_leases/orphaned_leases/done/dead/total/reclaimable/interrupted/live_holders`). |

Resume-readiness view: splits `leased` into **live** (a worker holds an unexpired
lease — actively in flight) vs **orphaned** (expired lease from a dead/spot-killed
worker), reports `reclaimable = pending + orphaned` (exactly what `resume`
re-dispatches, join-free), `interrupted` (`orphaned > 0`), and which workers hold
live leases. The alert condition for "a worker died, run `resume`" is
`interrupted: true`. Source: `forge-cli/src/main.rs` `cmd_audit`,
`forge-queue/src/sqlite.rs` `resume_audit`.

### `forge sweep`

| flag | type | default | what it does |
|---|---|---|---|
| `--checkpoint` | path | **required** | Runs one reap pass: re-queues leased items whose visibility timeout expired, prints `re-queued N expired lease(s)`, exits. (The run loop also reaps continuously; `sweep` is for a run that is not currently executing.) |

### `forge requeue`

Puts dead-lettered items back to `pending`, with a fresh retry budget, on the **same**
job. Exactly one of `--ids`, `--all` and `--reason` is required: reversing a terminal
state never guesses at scope. Follow it with `forge resume`.

| flag | type | default | what it does |
|---|---|---|---|
| `--checkpoint` | path | **required** | The job's checkpoint. Refused while any lease on it is live: stop the run first. |
| `--out` | path | **required** | The job's results file. Required because the dead records are **pruned** from `<out>.dead.jsonl`; an item requeued while its dead record stands would be re-run on a real GPU and its result discarded. |
| `--ids` | path | — | Requeue these ids only. Takes bare ids, one per line (`verify`'s `.missing.txt`), or JSONL carrying `custom_id` (a `.dead.jsonl`). |
| `--reason` | string | — | Requeue items whose recorded error contains this text, e.g. `connection`, leaving bad requests (`HTTP 4xx`) quarantined. |
| `--all` | bool flag | off | Requeue every dead-lettered item. |
| `--dry-run` | bool flag | off | Print the selection and change nothing. |
| `--json` | bool flag | off | Machine-readable report. |

### `forge subset`

Filters an input JSONL by a list of ids, to build the input of a **new** job: the right
tool when the requests themselves need editing. It reads and writes files, and touches
no checkpoint and no worker.

| flag | type | default | what it does |
|---|---|---|---|
| `--input` | path | **required** | The original input JSONL. |
| `--ids` | path | **required** | Ids to select, in either shape `requeue --ids` takes. Blank lines and `#` comments are ignored. |
| `--out` | path | **required** | Where the selected lines are written. |
| `--invert` | bool flag | off | Write the lines **not** listed instead. |

### `forge import`

| flag | type | default | what it does |
|---|---|---|---|
| `--input` | path | **required** | A closed-Batch-API JSONL: OpenAI (`body`), Anthropic (`params`), or Bedrock (`recordId`+`modelInput`). |
| `--out` | path | **required** | Normalized forge-native JSONL. Unusable/duplicate lines go to `<out>.reject.jsonl`. |
| `--endpoint` | `chat` \| `completions` \| `embeddings` | `chat` | Default for URL inference when a line has no `url` and the body shape is ambiguous. |

### `forge cost`

| flag | type | default | what it does |
|---|---|---|---|
| `--results` | path or object-store URL | **required** | Results written by `forge run`: a local JSONL, or the URL you passed as `--out` (`s3://…`, **needs `--features object_store`**) — usage is then summed straight from the `done/` result objects (one object at a time; dead-letters carry no usage). Streamed, bounded RAM either way. |
| `--gpu-cost` | f64 USD | — | Total GPU spend for the run. Takes precedence over the per-hour form. |
| `--gpu-usd-per-hour` | f64 | — | Spot $/GPU-hour; used with `--gpu-hours` when `--gpu-cost` is absent. |
| `--gpu-hours` | f64 | — | Wall-clock GPU-hours. |
| `--gpus` | f64 | `1.0` | Multiplies the per-hour cost. |
| `--online-per-mtok-input` | f64 | — | Online-API baseline $/1M input tokens (you name the price; forge never guesses). |
| `--online-per-mtok-output` | f64 | input price | Online-API baseline $/1M output tokens. |
| `--online-per-mtok-cached-input` | f64 | input price | Online-API baseline $/1M **cached input** tokens (providers bill cache hits at a discount, often ~10–25% of the input rate). When set, the baseline prices captured `cached_tokens` at this rate and the rest of the prompt at the full input rate — an honest apples-to-apples comparison against a prefix-caching online API. Omit and cached tokens price at the full input rate (conservative; never overstates savings). Cached/reasoning token counts come from the engine's `usage.prompt_tokens_details`/`completion_tokens_details` and are always printed in the breakdown. |
| `--by` | `model` \| `worker` | — | Add a line for each model that answered, or for each worker. |
| `--json` | bool flag | off | Machine-readable report. |

With `--by`, the report is followed by its lines, most tokens first (`by` and `lines` in
`--json`). They add up to the report:

```text
MODEL          ITEMS  PROMPT  COMPLETION  TOKENS  SHARE   ONLINE
llama-3.1-8b     400  222068       94415  316483  80.5%  $0.0900
llama-3.1-70b    100   54599       22129   76728  19.5%  $0.0215
```

The model is the one the response names, so behind a gateway it is what answered and not
what was asked for. The same online prices apply to every line. The GPU spend is not
divided among them: forge knows what the run cost, not which model spent it.

### `forge verify`

| flag | type | default | what it does |
|---|---|---|---|
| `--input` | path | **required** | The input JSONL (the `custom_id` universe). |
| `--results` | path or object-store URL | **required** | The results JSONL — its `<results>.dead.jsonl` sibling is read automatically (a dead-lettered id counts as terminal) — or the URL you passed as `--out` (`s3://…`, **needs `--features object_store`**): every terminal id (done **and** dead) is then read from the run's `_manifest/`, no dead sidecar involved. |
| `--missing-out` | path | `<results>.missing.txt` (`<input>.missing.txt` for object-store results) | Where missing ids are written (only created if something is missing). Always a local file — for object-store results there is no local results file to sit beside, so it defaults next to the input. |
| `--no-missing-out` | bool flag | off | Report counts only, no sidecar. |
| `--run-capacity` | usize | `1000000` | Ids buffered in RAM before spilling a sorted run. The sweep is **exact** regardless (external sort-merge, not a Bloom filter); this only trades RAM for temp files. |
| `--json` | bool flag | off | Machine-readable report. Exit is non-zero exactly when an id is missing (the CI gate). |

### `forge export` *(only in a `--features parquet` build)*

| flag | type | default | what it does |
|---|---|---|---|
| `--results` | path | **required** | Results JSONL to convert. |
| `--out` | path | **required** | Output Parquet file (one row per `custom_id`). |
| `--row-group-rows` | usize | `50000` | Rows buffered per row group (bounds RAM at 50M scale). |

### `forge serve-batch`

Serves the **OpenAI Batch REST API** (`/v1/files`, `/v1/batches`) over the existing
engine, so unmodified OpenAI-SDK code pointed at forge runs its batch flow. Source:
`ServeBatchArgs`/`cmd_serve_batch` in `forge-cli/src/main.rs`, `forge-batch` crate.

| flag | type | default | what it does |
|---|---|---|---|
| `--listen` | `host:port` | `127.0.0.1:8080` | Bind address for the REST server. |
| `--data-dir` | path | **required** | Root for uploaded files (`files/`) + per-batch checkpoints & results (`batches/<id>/`). Enough persists here that a **restart resumes**: batches are re-listed, any that drained while the server was down are re-finalized, and any left in flight have their fan-out restarted from the checkpoint. Do **not** run `forge resume` against a served batch — the restarted server is already draining that `ckpt.db`, and a second coordinator on one checkpoint is exactly what the lease fencing exists to prevent. |
| `--api-key` | string | *(none)*, or `FORGE_API_KEY` | Optional bearer token. When set, every route except `/v1/health` requires `Authorization: Bearer <token>`. Unset means open (trust the network), and an open server on a non-loopback `--listen` logs a warning at startup. **Prefer `FORGE_API_KEY`**: a flag value is visible in the process list. An empty value is refused. |
| `--threads` | usize | `2` | HTTP accept threads sharing the listener. |
| `--enforce-completion-window` | bool flag | off | End a batch as `expired` once its `completion_window` has passed, as OpenAI does. It keeps its results, and what it did not finish is in its error file. Off, a late batch goes on running and only `projection` and `forge_batches_late` say so. It goes for batches that are already there too: one that is past its window expires as soon as the server starts. See [API.md](./API.md#4-batch-rest-api-openai-compatible). |
| `--retention` | `12h`, `30d` | *(none: kept until deleted)* | Delete a batch this long after it ended, with its results, its output and error files and its copy of the input, and each uploaded input of that age that no batch needs. See [OPERATIONS.md](./OPERATIONS.md#how-long-serve-batch-keeps-data). |
| `--on-complete` | URL or program | *(none)*, or `FORGE_ON_COMPLETE` | Told of each batch that ends (completed, failed, expired or cancelled), with the batch object as payload. An `http(s)://` URL is POSTed it; anything else is a program that gets it on stdin. See [OPERATIONS.md](./OPERATIONS.md#when-a-batch-submitted-to-serve-batch-ends). |
| *(worker flags)* | | | The [Worker/dispatch flags](#workerdispatch-flags-shared-by-run-and-resume) — the fleet every batch fans out across. `--concurrency` caps each worker for **all** batches together: they share its in-flight limiter, cooldown, readiness and daily budget. How they divide it is up to their [`forge_priority`](./API.md#4-batch-rest-api-openai-compatible). |

See [API.md §Batch REST API](./API.md#4-batch-rest-api-openai-compatible) for the routes and the OpenAI object shapes.

## `forge-agent` CLI

Source: [`forge-agent/src/main.rs`](../forge-agent/src/main.rs). Optional
binary; the plain `forge` CLI never needs it.

### `forge-agent watch` — in-VM spot-interruption detector

| flag | type | default | what it does |
|---|---|---|---|
| `--cloud` | `aws` \| `gcp` \| `azure` | `aws` | Which link-local metadata service to poll (AWS IMDSv2 `spot/instance-action` + rebalance; GCP/Azure equivalents). The process **exits when a notice arms** — hook your graceful stop on that. |
| `--interval-secs` | u64 | `5` | Poll interval. Design to the smallest window: AWS ~120s, **GCP/Azure ~30s**. |
| `--worker-id` | string | `agent` | Stamped on the advisory notice. |

### `forge-agent run` — lease-proxy agent on the spot box

| flag | type | default | what it does |
|---|---|---|---|
| `--coordinator` | URL | **required** | Remote coordinator base URL (a `forge-agent serve`). |
| `--engine` | URL | **required** | The local OpenAI-compatible endpoint this box fronts. |
| `--worker-id` | string | `agent` | Lease owner / fencing key. |
| `--concurrency` | u32 ≥ 1 | `64` | In-flight cap = the engine's own cap; also sizes each lease pull. `0` is rejected. |
| `--endpoint` | `chat` \| `completions` \| `embeddings` | `chat` | Endpoint kind for items without their own path. |
| `--cloud` | `aws` \| `gcp` \| `azure` \| `none` | `none` | Spot watcher; a notice flips the one-way drain latch (stop pulling leases, finish in-flight if the window allows). `none` disables the in-VM drain. |
| `--lease-secs` | u64 | `120` | Lease visibility timeout requested from the coordinator. |
| `--interval-secs` | u64 | `5` | Spot-watch poll interval. |

Sends `FORGE_COORDINATOR_TOKEN` as a bearer token when it is set. Against a coordinator
that requires one, an agent without it, or with the wrong one, stops at its first
pull with a `401` error that names the variable.

### `forge-agent serve` — the coordinator side of the wire protocol

| flag | type | default | what it does |
|---|---|---|---|
| `--queue` | path | **required** | The SQLite queue DB (hydrate it separately, e.g. via `forge run`'s ingest). |
| `--out` | path | **required** | Results JSONL the coordinator writes (store-then-ack; single writer). |
| `--bind` | addr | `127.0.0.1:8080` | Bind address. **Loopback by default.** Any other bind requires `FORGE_COORDINATOR_TOKEN`, and without it `serve` exits before opening the queue. An open coordinator lets any reachable host pull prompts or post forged results. |
| `--lease-secs` | u64 | `120` | Default lease TTL when a pull doesn't ask (`lease_secs: 0`). |
| `--threads` | usize | `4` | Accept threads (blocking `tiny_http`; the queue's atomic lease keeps concurrent pulls disjoint). |
| `--insecure-no-auth` | bool | `false` | Serve a non-loopback bind with **no** token. Only for a network where every host that can reach the port is already trusted with every prompt and result. Logs a warning, and is ignored when `FORGE_COORDINATOR_TOKEN` is set. |

## Cargo features

All off by default so the static-musl `forge-cli` binary stays lean — CI asserts the
heavy stacks are absent from it. Source: the `[features]` tables in each crate's
`Cargo.toml`.

| feature | crate | what it adds |
|---|---|---|
| `parquet` | `forge-store` / `forge-cli` | `forge export` + `jsonl_to_parquet` (arrow/parquet stack, Snappy-only so it still builds musl-static). An **embeddings** run additionally emits a typed `embedding: FixedSizeList<Float32, D>` column, directly loadable into a warehouse or vector DB; `D` comes from the first result carrying a vector, a dead-letter reads back NULL (never a zero vector), and a file mixing widths is an error rather than a silent truncation. A non-embedding run keeps the original schema exactly. |
| `object_store` | `forge-store` / `forge-cli` | `ObjStore`: a `ResultStore` over S3/GCS/Azure/local with conditional-create idempotent writes + a `_manifest/` for O(emitted) resume, **and** `open_input_stream` for reading an input JSONL back out of a store. On `forge-cli` it wires the CLI: `forge run --input s3://…` and `--out s3://…` (and `resume` of such a run), plus `forge cost`/`forge verify` reading `--results` from the same URL. |
| `governor` | `forge-worker` | `WorkerSpec::rate_limit(req_per_sec)` / `HttpWorker::with_rate_limit` — a global GCRA req/sec ceiling per worker, orthogonal to AIMD (which caps in-flight concurrency, not rate). |
| `redb` | `forge-queue` | The pure-Rust `redb` queue backend — zero C toolchain for embedders; the CLI ships the bundled-SQLite backend. |

## Library defaults (for embedders of `forge-core`)

Values an embedder inherits unless overridden; the CLI overrides the first block from
its flags. Sources cited per row.

| knob | default | source |
|---|---|---|
| `RunConfig.lease_for` / `lease_max` | 300 s / 1800 s | `forge-core/src/run.rs` `impl Default for RunConfig` |
| `RunConfig.lease_batch` | 256 items per queue round-trip | same |
| `RunConfig.poll_interval` | 250 ms | same |
| `RunConfig.ready_grace` | 60 s | same |
| `RunConfig.load_aware` | `true` | same |
| `RunConfig.probe_every` | 5 s (`Duration::ZERO` = only at the start and when no worker is ready) | same |
| `RunConfig.retry` | `max_attempts` bounds how many **leases** an item may lose to workers that failed under it. The tries and backoff within one lease belong to the worker: set them with `HttpWorker::with_retry` | `RunConfig.retry` doc comment |
| `RetryPolicy` | 5 attempts, full-jitter backoff `rand(0, min(30 s, 500 ms · 2^attempt))` | `forge-core/src/retry.rs` |
| Retryable statuses | 429, 408, any 5xx (plus transport errors/timeouts); other 4xx are terminal, no retry | `forge-worker/src/lib.rs` `is_retryable_status` |
| `WorkerSpec` defaults | `concurrency_limit = 256`, `engine_hint = vllm`, `health_path = "/health"`, no rate limit | `forge-core/src/types.rs` `WorkerSpec::new` |
| `HttpWorker` HTTP timeouts | connect 10 s, request 600 s (batch generations can run minutes), health probe 5 s | `forge-worker/src/lib.rs` `build_client`, `PROBE_TIMEOUT` |
| `HttpWorker` TCP keepalive | probes after 15 s idle, every 5 s, 3 misses: a host that vanished without closing its connections is noticed in ~30 s, not at the request timeout | `forge-worker/src/lib.rs` `KEEPALIVE_*` |
| Unanswered health probes | a refused probe or an error status takes the worker out at once; an *unanswered* one only after 10 s of silence, since a saturated engine can be slow to answer. A worker that has never answered gets no such grace. An item whose retries run out during the silence goes back to the queue | `forge-worker/src/lib.rs` `HEALTH_SILENCE` |
| Load-metric fetch timeout | 2 s (best-effort; failure → load unknown → round-robin) | `forge-worker/src/lib.rs` `fetch_load` |
| AIMD | additive +1 permit per 8 consecutive 2xx, multiplicative halve on 429/5xx/connection error, bounded `[1, ceiling]`, always on. The ceiling is `concurrency_limit`, or below it while `--concurrency auto` or `--yield` holds it there | `forge-worker/src/limit.rs` `Limit`, `AIMD_INCREASE_AFTER` |
| `--concurrency auto` | starts at 8, holds a full window for 6 readings before trying more, at most 1024 | `forge-worker/src/pace.rs` `AUTO_START`, `HOLD`; `forge-core/src/types.rs` `AUTO_CONCURRENCY_MAX` |
| Adaptive lease growth | effective TTL = clamp(2 × peak successful-item latency, base, max) | `forge-core/src/run.rs` `adaptive_lease`, `LEASE_LATENCY_FACTOR` |
| `HttpCoordinator` timeouts | connect 10 s, request 120 s | `forge-agent/src/http.rs` |
| `HttpCoordinator` transport retry | a failed `send()` is retried up to 4 times (linear 50 ms × attempt backoff) within a 150 s total budget — safe *by effect*: result posts are lease-fenced + store-deduplicated, a lost pull just re-leases | `forge-agent/src/http.rs` `post_json`, `RETRY_BUDGET` |
| Agent loop (`forge-agent run`) | `poll_idle` 1 s, `max_idle_polls` 0 (daemon: runs until drained) | `forge-agent/src/main.rs` |

## State & data formats

What is on disk and what compatibility is promised — the reference summary.

| artifact | format | writer | compatibility notes |
|---|---|---|---|
| `--checkpoint` (e.g. `.forge/state.db`) | SQLite, WAL mode (`synchronous=NORMAL`, `busy_timeout=60000`) — tables `items` (the queue: `custom_id` PK, state `Pending/Leased/Done/DeadLetter`, attempts, lease), `job` (recorded input/output paths), `shards` (append-only **ingest seek checkpoints**: one `byte_offset_start/end` + `line_start/end` + `lines_hydrated` row per committed hydrate batch; a re-run of an interrupted ingest seeks to the max `byte_offset_end` instead of rescanning, and an offset past the current input's EOF triggers a full rescan) | the single coordinator process | Schema is `CREATE TABLE IF NOT EXISTS` (additive); there is **no `format_version` column yet** — treat a checkpoint as owned by the forge version that created it and finish a run before upgrading. The seek checkpoint assumes the input file is append-only (see [OPERATIONS §troubleshooting](./OPERATIONS.md#troubleshooting-symptom-first)). Source: `forge-queue/src/sqlite.rs` `SCHEMA`, `record_shard`/`hydrated_through`; `forge-shard/src/lib.rs` `ingest_jsonl_with_rejects`. |
| `<checkpoint>.budgets.json`, or `budgets.json` in the data dir | JSON: the UTC day, and what each worker with a daily budget was sent in it | `run`, `resume`, `serve-batch` | Only written with a [daily budget](#where-the-work-goes-zones-a-reserve-and-daily-budgets). Removing it begins the day again. |
| `<out>` results JSONL | one `{custom_id, response:{status_code, body}, usage, worker_id, zone, latency_ms, attempt, completed_at}` (`zone` only if the worker has one) per line, append-only, order-independent | coordinator (store-then-ack) | The stable contract is: keyed by `custom_id`, terminal exactly once across results+dead files. Map by id, never by position. |
| `<out>.dead.jsonl` | same shape with `error:{code, message}` instead of `response` | coordinator | Dead-letter sibling; read automatically by `forge verify`. |
| `<out>.reject.jsonl` | `{line_no, error, input}` per rejected input line | `run`/`import` ingest | Repair + re-ingest; never blocks the job. When `--out` is an object-store URL the sidecar is `<checkpoint>.reject.jsonl` instead (there is no local results file to sit next to). |
| `<results>.missing.txt` | one missing `custom_id` per line | `forge verify` | Only created when incomplete. Defaults to `<input>.missing.txt` for object-store results. |
| object-store results (`--out s3://…`, feature `object_store`) | one immutable JSON object per terminal result under `<out>/results/<job>/done\|dead/<custom_id>.json` (same `ItemResult` shape as the JSONL lines), plus a zero-byte `_manifest/<custom_id>` marker per terminal id | coordinator (conditional `PutMode::Create` = write-if-absent, idempotent) | `forge cost`/`forge verify` read back the **same `--out` URL** and expect exactly **one** `<job>` under `<out>/results/` (zero or several is an error). `<job>` = sanitized checkpoint file stem. Source: `forge-store/src/object_store_backend.rs`. |
| forge-proto wire | HTTP/1.1 + JSON, three POST routes (see [API.md](./API.md)) | — | Older peers tolerated: `usage`/`latency_ms`/`attempts` default when omitted (`#[serde(default)]`, `forge-proto/src/lib.rs`). No versioned envelope yet. |
