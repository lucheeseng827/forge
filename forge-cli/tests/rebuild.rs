//! `forge rebuild`: recover a lost checkpoint from the results that survived.
//!
//! The failure this guards is the most expensive one forge has, and it is silent.
//! A checkpoint is the only record of which items finished. Lose it — a spot
//! instance's root disk, a deleted PVC, a `--checkpoint` under `/tmp` — and the only
//! recovery used to be re-running the whole input. That is not merely slow: the
//! result store's emitted-id set short-circuits `put` for an id it already holds, so
//! every re-run item burns real GPU minutes and then has its result **dropped at the
//! door**. The run reports success. The results file is unchanged. The bill is
//! double.
//!
//! `the_naive_recovery_pays_the_whole_bill_twice` is that fingerprint, pinned as a
//! test so the regression is visible rather than theoretical, and
//! `rebuild_recovers_both_legs_so_only_the_missing_items_run` is the fix: after a
//! rebuild the engine is asked for exactly the items nobody has a result for.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use forge_core::{
    BatchRun, EndpointKind, Item, ItemState, Queue, RetryPolicy, RunConfig, WorkerSpec,
};
use forge_queue::SqliteQueue;
use forge_store::JsonlStore;
use forge_worker::HttpWorker;
use serde_json::{json, Value};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("forge-rebuild-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).expect("mkdir");
    d
}

fn item(i: usize) -> Item {
    Item {
        custom_id: format!("req-{i}"),
        method: "POST".into(),
        url: "/v1/chat/completions".into(),
        body: json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]}),
        status: ItemState::Pending,
        attempts: 0,
        leased_until: None,
        leased_by: None,
        last_error: None,
    }
}

/// The same items as an input JSONL on disk — what `rebuild --input` reads.
fn write_input(p: &Path, ids: impl IntoIterator<Item = usize>) -> usize {
    let mut n = 0;
    let mut s = String::new();
    for i in ids {
        s.push_str(&format!(
            r#"{{"custom_id":"req-{i}","method":"POST","url":"/v1/chat/completions","body":{{"model":"m","messages":[{{"role":"user","content":"hi"}}]}}}}"#
        ));
        s.push('\n');
        n += 1;
    }
    fs::write(p, s).expect("write input");
    n
}

fn fast_cfg(max_attempts: u32) -> RunConfig {
    RunConfig {
        lease_for: Duration::from_secs(30),
        lease_max: Duration::from_secs(30),
        lease_batch: 16,
        poll_interval: Duration::from_millis(10),
        ready_grace: Duration::from_secs(5),
        retry: RetryPolicy {
            max_attempts,
            base: Duration::from_millis(1),
            cap: Duration::from_millis(2),
        },
        load_aware: true,
        ..RunConfig::default()
    }
}

async fn engine(status: u16) -> MockServer {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/health"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&s)
        .await;
    let body = ResponseTemplate::new(status);
    let body = if status == 200 {
        body.set_body_json(json!({
            "choices": [{"message": {"content": "ok"}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}
        }))
    } else {
        body.set_body_string("engine fell over")
    };
    Mock::given(method("POST"))
        .respond_with(body)
        .mount(&s)
        .await;
    s
}

/// Inference requests the engine actually served — the measure of what a recovery
/// cost. Counts only the generation endpoint: health and load probes hit the same
/// mock, and a probe is not a GPU minute.
async fn inference_requests(s: &MockServer) -> usize {
    s.received_requests()
        .await
        .expect("request recording is on")
        .iter()
        .filter(|r| r.url.path().ends_with("/chat/completions"))
        .count()
}

/// Every path the engine was asked for, for a failure message that says which extra
/// request showed up rather than only that the count was wrong.
async fn paths(s: &MockServer) -> Vec<String> {
    s.received_requests()
        .await
        .expect("request recording is on")
        .iter()
        .map(|r| format!("{} {}", r.method, r.url.path()))
        .collect()
}

/// Run `ids` through `uri` into `out`, on a throwaway checkpoint — a past run whose
/// checkpoint is about to be "lost".
async fn past_run(ckpt: &Path, out: &Path, uri: String, ids: &[usize], max_attempts: u32) {
    let queue = SqliteQueue::open(ckpt).unwrap();
    let items: Vec<Item> = ids.iter().copied().map(item).collect();
    queue.enqueue(&items).await.unwrap();
    let worker =
        HttpWorker::new(WorkerSpec::new("w0", uri, EndpointKind::Chat).concurrency(4)).unwrap();
    BatchRun::new(queue, vec![worker], JsonlStore::new(out))
        .with_config(fast_cfg(max_attempts))
        .run()
        .await
        .unwrap();
}

fn run_rebuild(input: &Path, out: &Path, ckpt: &Path, json: bool) -> std::process::Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_forge"));
    c.arg("rebuild")
        .arg("--input")
        .arg(input)
        .arg("--out")
        .arg(out)
        .arg("--checkpoint")
        .arg(ckpt);
    if json {
        c.arg("--json");
    }
    c.output().expect("running forge rebuild")
}

fn rebuild(input: &Path, out: &Path, ckpt: &Path) -> (i32, Value) {
    let o = run_rebuild(input, out, ckpt, true);
    let code = o.status.code().expect("exit code, not a signal");
    let report = serde_json::from_slice(&o.stdout).unwrap_or_else(|e| {
        panic!(
            "parsing the JSON report ({e}); stdout={} stderr={}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    });
    (code, report)
}

fn lines(p: &Path) -> usize {
    fs::read_to_string(p)
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

/// Stage the disaster: req-0..3 succeeded, req-4..5 dead-lettered, req-6..7 never ran,
/// and both checkpoints are gone. Returns (dir, input, out, dead).
async fn staged(name: &str) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
    let d = dir(name);
    let out = d.join("results.jsonl");
    let dead = d.join("results.jsonl.dead.jsonl");
    let input = d.join("in.jsonl");
    write_input(&input, 0..8);

    let good = engine(200).await;
    past_run(&d.join("lost-a.db"), &out, good.uri(), &[0, 1, 2, 3], 2).await;
    drop(good);

    // A second past run, same output path, against a broken engine: one attempt each,
    // so both land in the dead-letter sibling rather than retrying for a while.
    let broken = engine(500).await;
    past_run(&d.join("lost-b.db"), &out, broken.uri(), &[4, 5], 1).await;
    drop(broken);

    assert_eq!(lines(&out), 4, "four successes survived");
    assert_eq!(lines(&dead), 2, "two dead-letters survived");

    // The disaster itself.
    fs::remove_file(d.join("lost-a.db")).unwrap();
    fs::remove_file(d.join("lost-b.db")).unwrap();

    (d, input, out, dead)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_recovers_both_legs_so_only_the_missing_items_run() {
    let (d, input, out, dead) = staged("roundtrip").await;
    let ckpt = d.join("rebuilt.db");

    let (code, r) = rebuild(&input, &out, &ckpt);

    // Both legs recovered, kept apart: successes are done, dead-letters are dead.
    assert_eq!(r["hydrated"], 8, "the input is the id universe");
    assert_eq!(r["recovered_done"], 4);
    assert_eq!(r["recovered_dead"], 2);
    assert_eq!(r["not_in_input"], 0);
    assert_eq!(r["store_records_unreadable"], 0);
    assert_eq!(
        r["pending"], 2,
        "only req-6 and req-7 are genuinely missing"
    );
    assert_eq!(r["done"], 4);
    assert_eq!(r["dead"], 2);
    assert_eq!(
        code, 2,
        "work remains, so the exit code sends the pipeline to `resume`"
    );

    // And now the measurement that matters: a resume over the rebuilt checkpoint asks
    // the engine for exactly the two items nobody holds a result for.
    let good = engine(200).await;
    let queue = SqliteQueue::open(&ckpt).unwrap();
    let worker =
        HttpWorker::new(WorkerSpec::new("w0", good.uri(), EndpointKind::Chat).concurrency(4))
            .unwrap();
    let totals = BatchRun::new(queue, vec![worker], JsonlStore::new(&out))
        .with_config(fast_cfg(2))
        .run()
        .await
        .unwrap();

    assert_eq!(
        inference_requests(&good).await,
        2,
        "the four finished items must not be re-run; engine saw {:?}",
        paths(&good).await
    );
    // The run's totals are read off the checkpoint at the end, so they describe the
    // whole job and not just this leg of it: the recovered work counts as done, which
    // is what makes the job reportable as finished across the recovery boundary.
    assert_eq!((totals.items_done, totals.items_dead), (6, 2));
    assert_eq!(totals.items_total, 8);
    assert_eq!(lines(&out), 6, "the two new results landed beside the four");
    assert_eq!(lines(&dead), 2, "the dead-letter ledger is untouched");

    let _ = fs::remove_dir_all(&d);
}

/// The cost this command exists to avoid, pinned so it stays visible: hydrating a
/// fresh checkpoint from the same input re-runs every finished item AND throws each
/// result away, because the store already holds that id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_naive_recovery_pays_the_whole_bill_twice() {
    let (d, _input, out, _dead) = staged("naive").await;
    let naive = d.join("naive.db");

    let good = engine(200).await;
    let queue = SqliteQueue::open(&naive).unwrap();
    // What "re-run the whole input" means in practice.
    let items: Vec<Item> = (0..8).map(item).collect();
    queue.enqueue(&items).await.unwrap();
    let worker =
        HttpWorker::new(WorkerSpec::new("w0", good.uri(), EndpointKind::Chat).concurrency(4))
            .unwrap();
    BatchRun::new(queue, vec![worker], JsonlStore::new(&out))
        .with_config(fast_cfg(2))
        .run()
        .await
        .unwrap();

    assert_eq!(
        inference_requests(&good).await,
        8,
        "every item is re-run, the six already-terminal ones included; engine saw {:?}",
        paths(&good).await
    );
    // Six of those eight results were discarded at the door: the results file only
    // grew by the two that were genuinely new.
    assert_eq!(
        lines(&out),
        6,
        "4 surviving + 2 new; the 4 re-runs of finished items were dropped by the \
         store's emitted-id set, and the 2 re-runs of dead items with them"
    );
    let _ = fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuilding_is_idempotent() {
    let (d, input, out, _dead) = staged("idempotent").await;
    let ckpt = d.join("rebuilt.db");

    let (_, first) = rebuild(&input, &out, &ckpt);
    assert_eq!(first["recovered_done"], 4);

    // A second rebuild into the same checkpoint is refused — it is not fresh any more
    // — which is itself the guard against a half-understood re-run.
    let o = run_rebuild(&input, &out, &ckpt, false);
    assert_eq!(
        o.status.code(),
        Some(3),
        "a checkpoint that already holds items is a usage error, not a retry"
    );
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        err.contains("holding 8 items") && err.contains("forge resume"),
        "the refusal must say what it found and what to do instead; got: {err}"
    );

    // Settling into a checkpoint that already holds the rows is still a no-op where it
    // can happen (a fresh path pointed at the same surviving results).
    let again = d.join("rebuilt-2.db");
    let (_, second) = rebuild(&input, &out, &again);
    assert_eq!(second["recovered_done"], 4);
    assert_eq!(second["recovered_dead"], 2);
    assert_eq!(second["pending"], 2);

    let _ = fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn results_the_input_does_not_claim_are_reported_not_invented() {
    let (d, _input, out, _dead) = staged("mismatch").await;
    // The operator points at an input that only covers half the surviving results —
    // the wrong file, or another job's results under the same prefix.
    let narrow = d.join("narrow.jsonl");
    write_input(&narrow, [0, 1, 6]);
    let ckpt = d.join("rebuilt.db");

    let (code, r) = rebuild(&narrow, &out, &ckpt);

    assert_eq!(r["hydrated"], 3);
    assert_eq!(r["recovered_done"], 2, "req-0 and req-1 are in both");
    assert_eq!(r["recovered_dead"], 0);
    assert_eq!(
        r["not_in_input"], 4,
        "req-2, req-3 (done) and req-4, req-5 (dead) are in the store only"
    );
    assert_eq!(r["total"], 3, "and no row was invented for them");
    assert_eq!(r["pending"], 1, "req-6 still has to run");
    assert_eq!(code, 2);

    let _ = fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torn_result_line_is_counted_and_its_item_re_runs() {
    let (d, input, out, _dead) = staged("torn").await;
    // A SIGKILL mid-write leaves a fragment. Recovering 3 of 4 is the right trade;
    // losing all 4 because of one bad line is not.
    let mut s = fs::read_to_string(&out).unwrap();
    s.push_str(r#"{"custom_id":"req-6","respon"#);
    fs::write(&out, s).unwrap();
    let ckpt = d.join("rebuilt.db");

    let (code, r) = rebuild(&input, &out, &ckpt);

    assert_eq!(
        r["recovered_done"], 4,
        "the four whole records still recover"
    );
    assert_eq!(r["store_records_unreadable"], 1);
    assert_eq!(
        r["pending"], 2,
        "req-6 stays pending and will re-run, which is the safe side to err on"
    );
    assert_eq!(code, 2);

    let _ = fs::remove_dir_all(&d);
}

/// A rebuild of a run that had in fact finished says so, and says it in the exit code:
/// nothing to resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fully_recovered_run_needs_no_resume() {
    let d = dir("complete");
    let out = d.join("results.jsonl");
    let input = d.join("in.jsonl");
    write_input(&input, 0..4);
    let good = engine(200).await;
    past_run(&d.join("lost.db"), &out, good.uri(), &[0, 1, 2, 3], 2).await;
    drop(good);
    fs::remove_file(d.join("lost.db")).unwrap();

    let (code, r) = rebuild(&input, &out, &d.join("rebuilt.db"));
    assert_eq!(r["recovered_done"], 4);
    assert_eq!(r["pending"], 0);
    assert_eq!(code, 0, "complete: there is nothing for a resume to do");

    let _ = fs::remove_dir_all(&d);
}

/// A mistyped `--out` must not look like a successful rebuild. Left to run, it would
/// recover nothing, leave the whole input pending, and hand back a checkpoint
/// indistinguishable from a fresh `run`'s — so the operator pays the full bill
/// believing they had avoided it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_results_path_with_nothing_there_is_refused() {
    let (d, input, _out, _dead) = staged("typo").await;

    let o = run_rebuild(
        &input,
        &d.join("reslts.jsonl"),
        &d.join("rebuilt.db"),
        false,
    );
    assert_eq!(
        o.status.code(),
        Some(3),
        "a typo is a usage error, not a run"
    );
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        err.contains("no results to rebuild from") && err.contains("forge run"),
        "the refusal must name both paths it looked for and the alternative; got: {err}"
    );
    assert!(
        !d.join("rebuilt.db").exists(),
        "and it must leave no checkpoint behind"
    );

    let _ = fs::remove_dir_all(&d);
}

/// The guard the existence check could not give: a results file that is *there* but
/// holds nothing recoverable.
///
/// This is the mistyped-path failure wearing a disguise — a stale zero-byte file, a
/// results path truncated by the same crash that took the checkpoint — and left to run
/// it is the most expensive outcome the command has: it recovers nothing, leaves every
/// item pending, and returns a checkpoint indistinguishable from a fresh `run`'s. The
/// operator pays the entire bill believing they had avoided it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn results_that_exist_but_hold_nothing_are_refused_not_billed() {
    let (d, input, _out, _dead) = staged("empty-results").await;
    let ckpt = d.join("rebuilt.db");

    for (name, body) in [("zero.jsonl", ""), ("blank.jsonl", "\n\n   \n")] {
        let empty = d.join(name);
        fs::write(&empty, body).unwrap();

        let o = run_rebuild(&input, &empty, &ckpt, false);
        assert_eq!(
            o.status.code(),
            Some(3),
            "{name}: a store with nothing in it is a usage error, not a rebuild that \
             recovered zero"
        );
        let err = String::from_utf8_lossy(&o.stderr);
        assert!(
            err.contains("holds no terminal results"),
            "{name}: the refusal must say the store was empty; got: {err}"
        );
        assert!(
            !ckpt.exists() && !sibling_path(&ckpt, ".rebuilding").exists(),
            "{name}: and it must leave neither a checkpoint nor a scratch file"
        );
    }

    let _ = fs::remove_dir_all(&d);
}

/// A run that only ever dead-lettered has an empty `done` leg — and must still rebuild.
/// The emptiness guard above reads the first page, so it has to see *through* the empty
/// leg to the dead one rather than stopping at it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_only_store_still_rebuilds() {
    let d = dir("dead-only");
    let out = d.join("results.jsonl");
    let input = d.join("in.jsonl");
    write_input(&input, 0..4);

    let broken = engine(500).await;
    past_run(&d.join("lost.db"), &out, broken.uri(), &[0, 1], 1).await;
    drop(broken);
    fs::remove_file(d.join("lost.db")).unwrap();
    // The successes file was never created, because nothing succeeded.
    assert!(!out.exists(), "no done leg at all");
    assert_eq!(lines(&sibling_path(&out, ".dead.jsonl")), 2);

    let ckpt = d.join("rebuilt.db");
    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2, "two items still have no result, so work remains");
    assert_eq!(r["recovered_done"], 0);
    assert_eq!(r["recovered_dead"], 2, "both dead-letters came back");
    assert_eq!(r["pending"], 2);

    let _ = fs::remove_dir_all(&d);
}

/// A rebuild that fails *after* claiming the path must leave the path rebuildable.
///
/// Otherwise the scratch file becomes a booby trap: every later attempt is refused
/// until the operator works out that a file they have never heard of has to be deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_rebuild_leaves_no_scratch_file_behind() {
    let (d, input, out, _dead) = staged("failed-midway").await;
    let ckpt = d.join("rebuilt.db");

    // Fails at ingest, which is past the point where the path is claimed.
    let o = run_rebuild(&d.join("not-here.jsonl"), &out, &ckpt, false);
    assert_ne!(o.status.code(), Some(0), "a missing input must not succeed");
    assert!(
        !ckpt.exists(),
        "no checkpoint is published from a failed rebuild"
    );
    assert!(
        !sibling_path(&ckpt, ".rebuilding").exists(),
        "and the scratch file is cleaned up, so the path can simply be rebuilt again"
    );
    assert!(
        !sibling_path(&ckpt, ".reject.jsonl").exists()
            && !sibling_path(&sibling_path(&ckpt, ".rebuilding"), ".reject.jsonl").exists(),
        "nor any reject sidecar, which a retry would otherwise append to"
    );

    // Proof that it really is rebuildable: the same path, with the right input.
    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2);
    assert_eq!(r["recovered_done"], 4);

    let _ = fs::remove_dir_all(&d);
}

/// The scratch file is the claim on a checkpoint path. One left behind by a SIGKILL —
/// or held by a rebuild running right now — refuses the next attempt rather than
/// letting two rebuilds interleave their rows into one queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_checkpoint_path_refuses_a_second_rebuild() {
    let (d, input, out, _dead) = staged("claimed").await;
    let ckpt = d.join("rebuilt.db");
    let scratch = sibling_path(&ckpt, ".rebuilding");
    fs::write(&scratch, b"").unwrap();

    let o = run_rebuild(&input, &out, &ckpt, false);
    assert_eq!(o.status.code(), Some(3), "a claimed path is a usage error");
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        err.contains(".rebuilding") && err.contains("delete"),
        "the refusal must name the file and say to delete it; got: {err}"
    );
    assert!(!ckpt.exists(), "and must not publish a checkpoint");

    // Clearing the claim makes the path usable again.
    fs::remove_file(&scratch).unwrap();
    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2);
    assert_eq!(r["recovered_done"], 4);

    let _ = fs::remove_dir_all(&d);
}

/// `--out x.reject.jsonl` with `--checkpoint x` names one path for both the results
/// being read and the reject sidecar being appended to. Refused before anything exists,
/// rather than letting ingest write into the file settlement is about to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reject_sidecar_is_never_the_results_file() {
    let (d, input, out, _dead) = staged("sidecar-clash").await;
    let ckpt = d.join("state.db");
    let clash = sibling_path(&ckpt, ".reject.jsonl");
    fs::copy(&out, &clash).unwrap();
    let before = fs::read(&clash).unwrap();

    let o = run_rebuild(&input, &clash, &ckpt, false);
    assert_eq!(
        o.status.code(),
        Some(3),
        "a self-overwriting run is refused"
    );
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        err.contains("reject sidecar") && err.contains("--out"),
        "the refusal must explain the collision; got: {err}"
    );
    assert_eq!(
        fs::read(&clash).unwrap(),
        before,
        "the results file must be untouched"
    );
    assert!(!ckpt.exists(), "and no checkpoint written");

    let _ = fs::remove_dir_all(&d);
}

/// A rebuild publishes its reject sidecar WITH the checkpoint, never before it.
///
/// The sink appends, and a failed rebuild can now simply be retried, so rejects
/// written straight to the final path would be there a second time afterwards —
/// quietly doubling every line in a file an operator repairs by hand. Two successive
/// checkpoint losses on one results set is the realistic way to hit it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_are_published_with_the_checkpoint_not_appended_across_rebuilds() {
    let (d, _input, out, _dead) = staged("rejects").await;

    // The eight ids the staged results belong to, plus one unparseable line.
    let input = d.join("with-junk.jsonl");
    write_input(&input, 0..8);
    let mut body = fs::read_to_string(&input).unwrap();
    body.push_str(
        "{ not json at all
",
    );
    fs::write(&input, &body).unwrap();

    let ckpt = d.join("rebuilt.db");
    let rejects = sibling_path(&ckpt, ".reject.jsonl");

    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2);
    assert_eq!(r["rejected"], 1, "the junk line was rejected");
    assert_eq!(r["hydrated"], 8, "the eight good ones still hydrated");
    assert_eq!(lines(&rejects), 1, "and preserved, once");
    assert!(
        !sibling_path(&sibling_path(&ckpt, ".rebuilding"), ".reject.jsonl").exists(),
        "the staged copy must not outlive the publish"
    );

    // Lose the checkpoint again and rebuild the same way. Before rejects were staged,
    // this appended a second copy of the same line to the file above.
    fs::remove_file(&ckpt).unwrap();
    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2);
    assert_eq!(r["rejected"], 1);
    assert_eq!(
        lines(&rejects),
        1,
        "the second rebuild replaces its sidecar rather than appending to it"
    );

    let _ = fs::remove_dir_all(&d);
}

/// Refusing an existing checkpoint must leave it exactly as it was — not one byte
/// different.
///
/// The refusal used to count rows through `SqliteQueue::open`, which applies the
/// schema, migrates, stamps a version and switches the journal mode before anything
/// is counted: an old checkpoint came out migrated by a command that then said it had
/// left it alone, and an empty or foreign file at the path got a forge schema written
/// into it. The zero-byte case is the sharp one, because `open` happily initialises
/// an empty file as a fresh database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusing_an_existing_checkpoint_does_not_modify_it() {
    let (d, input, out, _dead) = staged("untouched").await;

    // A real, populated checkpoint: the first rebuild's published output.
    let ckpt = d.join("rebuilt.db");
    let (code, _) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2);

    // A file that is there but is no checkpoint at all.
    let empty = d.join("empty.db");
    fs::write(&empty, b"").unwrap();

    for (path, expect) in [
        (&ckpt, "holding 8 items"),
        (&empty, "not a forge checkpoint"),
    ] {
        let before = fs::read(path).unwrap();
        let o = run_rebuild(&input, &out, path, false);
        assert_eq!(o.status.code(), Some(3), "{}: refused", path.display());
        let err = String::from_utf8_lossy(&o.stderr);
        assert!(
            err.contains(expect),
            "{}: said what it found; got: {err}",
            path.display()
        );
        assert_eq!(
            fs::read(path).unwrap(),
            before,
            "{}: the refused file must be byte-for-byte unchanged",
            path.display()
        );
        assert!(
            !sibling_path(path, "-wal").exists() && !sibling_path(path, "-shm").exists(),
            "{}: and no journal sidecars appear beside it",
            path.display()
        );
    }

    let _ = fs::remove_dir_all(&d);
}

/// A failure AFTER the snapshot is written must still publish nothing.
///
/// Publishing used to come first and the reject sidecar second, so a failure moving
/// the rejects reported an error for a checkpoint that was already live: the retry
/// then refused it as existing, and the scratch cleanup had deleted the rejects. Now
/// the checkpoint is the last step, so this failure leaves the path as it was. The
/// failure is forced by putting a directory where the sidecar has to land.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_after_the_snapshot_publishes_nothing() {
    let (d, _input, out, _dead) = staged("late-failure").await;
    let input = d.join("with-junk.jsonl");
    write_input(&input, 0..8);
    let mut body = fs::read_to_string(&input).unwrap();
    body.push_str("{ not json at all\n");
    fs::write(&input, &body).unwrap();

    let ckpt = d.join("rebuilt.db");
    let rejects = sibling_path(&ckpt, ".reject.jsonl");
    fs::create_dir_all(&rejects).unwrap();

    let o = run_rebuild(&input, &out, &ckpt, false);
    assert_ne!(
        o.status.code(),
        Some(2),
        "the rebuild must not report success"
    );
    assert!(
        !ckpt.exists(),
        "a failure before the commit point must leave no checkpoint; stderr: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    for suffix in [
        ".rebuilding",
        ".rebuilding.publish",
        ".rebuilding.reject.jsonl",
    ] {
        assert!(
            !sibling_path(&ckpt, suffix).exists(),
            "{suffix} must be cleaned up so the path can be rebuilt"
        );
    }

    // Clear the obstacle and the very same command succeeds, rejects and all.
    fs::remove_dir_all(&rejects).unwrap();
    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2);
    assert_eq!(r["recovered_done"], 4);
    assert_eq!(lines(&rejects), 1, "the reject arrives once");

    let _ = fs::remove_dir_all(&d);
}

/// What a kill -9 during publication leaves behind, and the retry the refusal
/// prescribes.
///
/// A SIGKILL cannot be landed inside `VACUUM INTO` deterministically, so this builds
/// its aftermath by hand: the claim file, a torn `.publish` snapshot, a stale WAL and
/// staged rejects beside it — and, because the snapshot is written to that temp file
/// rather than to the target, no checkpoint at all. A rebuild deletes only files it
/// created, so each refusal names every leftover and touches none of them (an operator
/// may keep a finished checkpoint at `.rebuilding.publish`); once the operator has
/// removed what was named, the retry goes through clean.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rebuild_killed_while_publishing_leaves_no_checkpoint_and_retries_cleanly() {
    let (d, input, out, _dead) = staged("killed-publishing").await;
    let ckpt = d.join("rebuilt.db");
    let claim = sibling_path(&ckpt, ".rebuilding");
    let leftovers = [
        (
            sibling_path(&claim, ".publish"),
            &b"SQLite format 3\0torn"[..],
        ),
        (sibling_path(&claim, "-wal"), &b"stale journal"[..]),
        // Rejects the killed attempt had staged, from an input since corrected.
        (
            sibling_path(&claim, ".reject.jsonl"),
            &b"{ stale reject\n"[..],
        ),
    ];
    fs::write(&claim, b"").unwrap();
    for (p, body) in &leftovers {
        fs::write(p, body).unwrap();
    }

    let o = run_rebuild(&input, &out, &ckpt, false);
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert_eq!(
        o.status.code(),
        Some(3),
        "the leftover claim refuses the retry"
    );
    assert!(
        !ckpt.exists(),
        "and there is no half-written checkpoint to resume"
    );
    for (p, _) in &leftovers {
        let name = p.file_name().unwrap().to_string_lossy();
        assert!(
            stderr.contains(&*name),
            "the refusal names {name}: {stderr}"
        );
    }

    // Deleting only the claim is not enough, and still nothing is deleted for us.
    fs::remove_file(&claim).unwrap();
    let o = run_rebuild(&input, &out, &ckpt, false);
    assert_eq!(o.status.code(), Some(3), "the leftovers refuse the retry");
    assert!(
        !claim.exists(),
        "the refused attempt released its own claim"
    );
    for (p, body) in &leftovers {
        assert_eq!(fs::read(p).unwrap(), *body, "{} untouched", p.display());
    }

    // Exactly what the refusals named, removed by the operator.
    for (p, _) in &leftovers {
        fs::remove_file(p).unwrap();
    }
    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2, "the retry goes through");
    assert_eq!(r["recovered_done"], 4);
    assert_eq!(r["recovered_dead"], 2);
    assert!(
        !sibling_path(&ckpt, ".reject.jsonl").exists(),
        "the clean input rejected nothing, so no reject file is published"
    );
    for suffix in [
        ".rebuilding.reject.jsonl",
        ".rebuilding",
        ".rebuilding.publish",
        ".rebuilding-wal",
    ] {
        assert!(
            !sibling_path(&ckpt, suffix).exists(),
            "{suffix} is gone after the retry"
        );
    }

    let _ = fs::remove_dir_all(&d);
}

/// Results exist, but not one belongs to this input — the wrong `--input`, or `--out`
/// naming another job's results. Every row would stay pending, and the checkpoint would
/// be a fresh `run`'s in disguise: its `resume` re-bills the whole input. Refused, and
/// the path is left as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn results_that_match_nothing_in_the_input_are_refused() {
    let (d, _input, out, _dead) = staged("no-match").await;
    let other = d.join("other-job.jsonl");
    write_input(&other, 100..104);
    let ckpt = d.join("rebuilt.db");

    let o = run_rebuild(&other, &out, &ckpt, false);
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert_eq!(
        o.status.code(),
        Some(3),
        "a usage refusal; stderr: {stderr}"
    );
    assert!(stderr.contains("matched"), "it says why: {stderr}");
    assert!(!ckpt.exists(), "no checkpoint was published");
    for suffix in [".rebuilding", ".rebuilding.publish", ".reject.jsonl"] {
        assert!(
            !sibling_path(&ckpt, suffix).exists(),
            "{suffix} left behind"
        );
    }

    let _ = fs::remove_dir_all(&d);
}

/// `--input` named like one of this rebuild's own working files. The staged rejects
/// are renamed at publish and every `.rebuilding*` file is deleted by the cleanup, so
/// an input at any of those paths would be moved or destroyed — the one file a later
/// recovery cannot do without. Refused before anything is touched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_input_at_one_of_the_rebuilds_own_paths_is_refused_and_kept() {
    let (d, input, out, _dead) = staged("input-owned").await;
    let ckpt = d.join("state.db");
    let body = fs::read(&input).unwrap();
    for suffix in [
        ".rebuilding.reject.jsonl",
        ".rebuilding.publish",
        ".rebuilding",
        ".reject.jsonl",
    ] {
        let at = sibling_path(&ckpt, suffix);
        fs::write(&at, &body).unwrap();

        let o = run_rebuild(&at, &out, &ckpt, false);
        assert_eq!(
            o.status.code(),
            Some(3),
            "--input {suffix} must be refused; stderr: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        assert_eq!(
            fs::read(&at).unwrap(),
            body,
            "--input {suffix} is untouched"
        );
        assert!(!ckpt.exists());
        fs::remove_file(&at).unwrap();
    }

    let _ = fs::remove_dir_all(&d);
}

/// `--out` naming the input file. Every request line has a `custom_id`, which is all
/// the terminal reader asks of a result line, so each item would settle `done` with
/// nothing behind it and `resume` would skip the lot. Refused before anything exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_input_file_is_never_read_as_results() {
    let (d, input, _out, _dead) = staged("out-is-input").await;
    let ckpt = d.join("rebuilt.db");
    let before = fs::read(&input).unwrap();

    let o = run_rebuild(&input, &input, &ckpt, false);
    assert_eq!(
        o.status.code(),
        Some(3),
        "stderr: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(!ckpt.exists());
    assert_eq!(fs::read(&input).unwrap(), before);

    let _ = fs::remove_dir_all(&d);
}

/// The lost checkpoint's journal is still beside the target. SQLite attaches `-wal`
/// and `-shm` to a database by name, so the rebuilt file's first `resume` would replay
/// the old run's pages into it. Refused, naming the file, and nothing deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_journal_at_the_target_is_refused_not_adopted() {
    let (d, input, out, _dead) = staged("stale-journal").await;
    let ckpt = d.join("rebuilt.db");
    for suffix in ["-wal", "-shm"] {
        let journal = sibling_path(&ckpt, suffix);
        fs::write(&journal, b"old run").unwrap();

        let o = run_rebuild(&input, &out, &ckpt, false);
        let stderr = String::from_utf8_lossy(&o.stderr);
        assert_eq!(o.status.code(), Some(3), "{suffix}: {stderr}");
        assert!(
            stderr.contains(suffix),
            "the refusal names {suffix}: {stderr}"
        );
        assert_eq!(
            fs::read(&journal).unwrap(),
            b"old run",
            "{suffix} is untouched"
        );
        assert!(!ckpt.exists());
        fs::remove_file(&journal).unwrap();
    }

    let _ = fs::remove_dir_all(&d);
}

/// A results path that is a hard link to the input has its own canonical name, so
/// comparing names misses it — and its request lines would settle as results.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn results_hard_linked_to_the_input_are_refused() {
    let (d, input, _out, _dead) = staged("hard-linked").await;
    let linked = d.join("results-link.jsonl");
    fs::hard_link(&input, &linked).unwrap();
    let ckpt = d.join("rebuilt.db");

    let o = run_rebuild(&input, &linked, &ckpt, false);
    assert_eq!(
        o.status.code(),
        Some(3),
        "stderr: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(!ckpt.exists());

    let _ = fs::remove_dir_all(&d);
}

/// The reject file always describes the checkpoint it is published with. A retry
/// whose corrected input rejects nothing must not leave the previous attempt's ledger
/// beside the new checkpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_that_rejects_nothing_leaves_no_stale_ledger() {
    let (d, input, out, _dead) = staged("stale-ledger").await;
    let ckpt = d.join("rebuilt.db");
    let rejects = sibling_path(&ckpt, ".reject.jsonl");
    fs::write(&rejects, b"{ an old rejected line\n").unwrap();

    let (code, r) = rebuild(&input, &out, &ckpt);
    assert_eq!(code, 2);
    assert_eq!(r["rejected"], 0);
    assert!(
        !rejects.exists(),
        "no rejects this time, so no reject file beside the checkpoint"
    );

    let _ = fs::remove_dir_all(&d);
}

/// A `file://` input is still a local file, and one of the rebuild's own paths would
/// be deleted by its cleanup. The object-store build accepts such URLs, so it must
/// check them the same way as plain paths.
#[cfg(feature = "object_store")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_url_input_at_one_of_the_rebuilds_own_paths_is_refused() {
    let (d, input, out, _dead) = staged("file-url-input").await;
    let ckpt = d.join("state.db");
    let at = sibling_path(&ckpt, ".rebuilding.publish");
    fs::copy(&input, &at).unwrap();
    let body = fs::read(&at).unwrap();
    let abs = at.canonicalize().unwrap();
    let mut path = abs.to_string_lossy().replace('\\', "/");
    if let Some(rest) = path.strip_prefix("//?/") {
        path = rest.to_string();
    }
    let url = if path.starts_with('/') {
        format!("file://{path}")
    } else {
        format!("file:///{path}")
    };

    let o = run_rebuild(Path::new(&url), &out, &ckpt, false);
    assert_eq!(
        o.status.code(),
        Some(3),
        "stderr: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(fs::read(&at).unwrap(), body, "the input is untouched");

    let _ = fs::remove_dir_all(&d);
}

/// `sibling` from the binary, duplicated for the tests that assert on the paths it
/// derives (`<base><suffix>`, not `with_extension`).
fn sibling_path(base: &Path, suffix: &str) -> PathBuf {
    let mut s = base.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}
