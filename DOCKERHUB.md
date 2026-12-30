# forge — batch-inference coordinator

Fan a giant JSONL of prompts across N workers — any OpenAI-compatible engine
(vLLM / SGLang / llama.cpp / Ollama / …) or hosted provider endpoint
(OpenAI-compatible or Anthropic-Messages-compatible) — survive kills and spot
interruptions, and prove completeness, as a single static binary. This image **is** that binary: FROM scratch, ~5 MB, no
shell, no libc, nonroot. forge is the orchestration shell only — it never runs
inference and never provisions instances; your engines stay where they are.

Source, docs, benchmarks: <https://github.com/lucheeseng827/forge> (Apache-2.0)

## Where it fits

`forge` is the **coordinator** between the jobs you submit and the engines that
run them: it owns the work queue, sharding, lease/retry, checkpoint, and result
aggregation — and nothing else. It never runs inference and never provisions
GPUs; your engines stay where they are, and the boxes on the right are yours.

![forge takes batches from the OpenAI SDK, its CLI or an app embedding forge-core, shards them into a durable queue it leases to your OpenAI-compatible engines or hosted OpenAI and Anthropic APIs, retries and checkpoints every result, and writes results.jsonl with a dead-letter file locally or to S3, GCS or Azure.](https://mancube.net/assets/dockerhub/forge.svg)

- **Upstream** — whoever submits work: unmodified OpenAI-SDK code against the
  `serve-batch` REST front door (`/v1/files`, `/v1/batches`), the `forge` CLI on a
  JSONL of OpenAI Batch-format requests, or an app embedding `forge-core`. forge
  takes a batch, not a connection.
- **forge** — one static binary: shards the input into a durable queue, leases
  items to workers, retries/dead-letters, checkpoints every result by `custom_id`,
  and aggregates — so a kill or spot-eviction resumes with zero double-work.
- **Downstream** — any OpenAI-compatible engine (vLLM / SGLang / llama.cpp /
  Ollama) on your own GPUs, or a hosted OpenAI/Anthropic-compatible API. Results
  land as a matched JSONL + dead-letter sidecar locally, or in S3/GCS/Azure.

## Tags

| Tag | What |
|---|---|
| `latest`, `v0.5.0` | multi-arch manifest: `linux/amd64` + `linux/arm64` |
| `v0.5.0-amd64`, `v0.5.0-arm64` (and prior versions) | pinned single-arch |

Pin a version tag (`mancube/forge:v0.5.0`) in anything you deploy; `latest` moves.

## What's new

**v0.5.0** — urgent work first, on your own GPUs, inside your borders.

- **Breaking:** an item goes only to a worker that serves the `model` it names. Engines that
  run one model under different names need the same `--served-model-name`.
- **Breaking:** a command line that forge cannot read exits with `3`. It was `2`, which means
  "run `forge resume`". In `--workers`, `;` now begins an endpoint's options.
- **Breaking:** what `serve-batch` refuses is answered in OpenAI's JSON, and its data is closed
  to other users of the machine.
- **Priority:** `forge_priority` in a batch's `metadata` puts it ahead of the others on the
  same GPUs. `low` goes on slowly and does not stop.
- **Zones:** `;zone=eu` on a worker, and `--zone eu` or `forge_zone` in `metadata`. The work
  stays there, also in an outage, and each result says where it was answered.
- **A reserve:** a `;reserve` endpoint gets only what the others will not finish in time.
- **Daily budgets:** `;daily-requests=` and `;daily-tokens=` for each endpoint, kept over a
  restart.
- **`serve-batch --retention 30d`** deletes old batches, their results and their inputs.
- **One fleet can serve different models.**
- **`serve-batch` tells you when a batch ends** (`--on-complete`), can end a late one
  (`--enforce-completion-window`), and keeps its `metadata`.
- **`files.create` of the OpenAI SDKs** stores the file and not the form around it, and a
  refusal says why.
- Checkpoints and data from v0.4.x carry on where they were. Finish work that is pinned to a
  zone before you go back to an older version.

**v0.4.1** — dependencies with known vulnerabilities are updated.

- **Security:** the TLS client that reaches your engines, URL and JSON parsing, and the
  bundled SQLite behind checkpoints. We know of no attack on forge that uses them.
- Checkpoints from v0.4.0 open unchanged.

**v0.4.0** — forge looks after the fleet it is given.

- **Breaking:** `serve-batch` times (`created_at` and every other `*_at`) are now Unix
  seconds, as in the OpenAI API. They were milliseconds.
- **A GPU that dies mid-run no longer takes good work with it.** Its items go to the other
  workers, and it is used again once it answers. If the whole fleet goes, the run stops
  with everything unfinished ready for `forge resume`.
- **Several batches no longer overrun one engine:** they share its limit.
- **`forge fleet`** shows which endpoints answer, what they serve and how busy they are,
  without sending any inference.
- **A finish time** in `forge status` and on each served batch.
- **Opt-in: `--concurrency auto`** finds each engine's limit, and **`--yield`** makes room
  when other people use the same GPUs. Both have only been run against a simulated engine,
  never a real GPU, so try them on one worker first.
- **`forge rebuild`** recovers a lost checkpoint from the results you still have.
- **`forge cost --by model|worker`**, and `forge-agent` is now in this image
  (`--entrypoint /forge-agent`).
- Checkpoints and data from v0.3.0 carry on where they were.

**v0.3.0** — both servers are safe to bind beyond loopback, and the OpenAI front
door does what SDK code expects, mid-run included.

- **Breaking:** `forge-agent serve` refuses a non-loopback `--bind` without
  `FORGE_COORDINATOR_TOKEN` (set it on the coordinator and every agent), unless you
  pass `--insecure-no-auth`. Keep agents and coordinator on the same minor.
- **Authenticated coordinator wire:** bearer token checked in constant time before the
  body is read; request bodies capped at 64 MiB.
- **Mid-run results:** `GET /v1/batches/{id}/results` streams every finished line with
  a tailing cursor, including from cancelled and failed batches.
- **`GET /v1/files` and `DELETE /v1/files/{id}`**, so `files.list()` / `files.delete()`
  work; `batches.list()` now paginates and ends.
- **`serve-batch` reads its key from `FORGE_API_KEY`**, keeping it out of the process
  list; a blank key is a startup error.
- **Cancel matches OpenAI:** `cancelling` until the run has stopped, then `cancelled`.
- **Security:** fixed unauthenticated requests that could abort or freeze either server
  (oversized declared bodies, chunked-body smuggling, connection resets, descriptor
  exhaustion) via a patched HTTP layer. It still has no read timeouts, so front any
  port an untrusted network can reach with a reverse proxy.
- **Lower memory:** finalizing a batch streams its output instead of holding it in RAM.
- Helm chart `0.3.0` passes the key as `FORGE_API_KEY` and defaults to this image.

**v0.2.1**

- Queue leasing no longer sorts the whole pending set per item: **7.7 → 2,830
  items/s** at 1M items.
- `forge-agent run` exits once the queue drains, so spot boxes are released instead of
  idling.
- The image ships a `/data` owned by its user, and an unwritable checkpoint directory
  says so; the quick starts below run as the directory's owner.

Full history: [CHANGELOG.md](https://github.com/lucheeseng827/forge/blob/main/CHANGELOG.md).

## Quick start — run a batch

```sh
# input.jsonl: one OpenAI Batch-format request per line, keyed by custom_id
docker run --rm --network host --user "$(id -u):$(id -g)" \
  -v "$PWD:/work" -w /work \
  mancube/forge:v0.5.0 \
  run --input input.jsonl \
      --workers http://gpu1:8000,http://gpu2:8000 \
      --engine vllm --concurrency 256 \
      --out results.jsonl --checkpoint state.db
```

Kill it mid-run (or lose the box) and run the same command again — it
**resumes**: the checkpoint is the queue state, already-stored results are never
re-run, and `verify` proves every input id reached a terminal result.

```sh
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/work" -w /work mancube/forge:v0.5.0 \
  status --checkpoint state.db          # counts, success rate, failure mix
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/work" -w /work mancube/forge:v0.5.0 \
  verify --input input.jsonl --results results.jsonl
```

`--user` runs the container as the owner of the directory you mount. The image's
own user (uid `65532`) owns nothing on your machine or a CI runner, so without it
forge cannot create its checkpoint there and stops with
`unable to open database file`, naming the directory.

## Quick start — the OpenAI Batch REST front door

```sh
docker run --rm -p 8080:8080 -v forge-data:/data -e FORGE_API_KEY \
  mancube/forge:v0.5.0 \
  serve-batch --listen 0.0.0.0:8080 --data-dir /data \
    --workers http://gpu1:8000 --engine vllm --concurrency 256
```

The key comes from the environment (`-e FORGE_API_KEY` passes your shell's value
through), so it never appears in the container's process list. `--api-key` still
works, but it would.

Unmodified OpenAI SDK code (`files.create` → `batches.create` → poll →
`files.content`) then runs its batch flow against **your own engines** — with
live per-item progress. The OpenAI contract only stamps `output_file_id` when a
batch reaches `completed`; to read results **mid-run**, or from a cancelled or
failed batch, use forge's `GET /v1/batches/{id}/results`, which streams every
finished line and returns a cursor for tailing. `/v1/health` is the
unauthenticated liveness route; everything else requires the bearer key.

## Kubernetes

The chart is published as an OCI artifact right beside this image:

```sh
helm install forge oci://registry-1.docker.io/mancube/forge-chart --version 0.5.0 \
  --set 'serveBatch.workers={http://vllm-0.engines.svc:8000}' \
  --set 'serveBatch.apiKey=<bearer key>'
```

The same chart ships in the repo
([`deploy/helm/forge`](https://github.com/lucheeseng827/forge/tree/main/deploy/helm/forge)):
`serve-batch` as a Deployment (PVC, probes, Secret-backed key) and one-shot
`forge run` as a Job whose PVC-backed checkpoint turns pod evictions into
resumes. It defaults to this image.

## Notes

- `--concurrency` must match each engine's own limit (vLLM `--max-num-seqs`,
  SGLang `--max-running-requests`, llama-server `--parallel`) — it is the
  ceiling of forge's adaptive (AIMD) limiter, not a wish. `--concurrency auto` finds it
  for you (new in v0.4.0).
- Measured coordinator footprint: ~10 MB RSS, <1% of one core while saturating
  a multi-node fleet — see
  [BENCHMARKS.md](https://github.com/lucheeseng827/forge/blob/main/BENCHMARKS.md).
- The container needs outbound HTTP(S) to your engines only. Upstream API keys
  (if any) come from the environment; nothing is ever written to the image.
- Checkpoints, results, and uploaded batch files are **plaintext** on the
  mounted volume — apply volume encryption/permissions per your data class.
