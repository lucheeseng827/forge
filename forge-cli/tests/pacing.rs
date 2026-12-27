//! `--concurrency auto` and `--yield`, over real sockets, against an engine that runs so
//! many requests at once, queues the rest and says so. The rules themselves are tested as
//! arithmetic in `forge-worker/src/pace.rs`; what is tested here is that the figures they
//! need arrive, and that what they decide reaches the dispatcher.

#[path = "support/engine.rs"]
mod engine;

use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use engine::Engine;
use forge_core::{BatchRun, EndpointKind, Item, ItemState, Queue, RunConfig, Worker, WorkerSpec};
use forge_queue::SqliteQueue;
use forge_store::JsonlStore;
use forge_worker::HttpWorker;
use serde_json::json;

fn dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("forge-pacing-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn spec(e: &Engine) -> WorkerSpec {
    WorkerSpec::new("w0", e.url(), EndpointKind::Chat)
}

/// More work than any of these tests lets finish, and the switch that ends it.
async fn endless_run(
    name: &str,
    worker: &HttpWorker,
) -> (Arc<AtomicBool>, tokio::task::JoinHandle<u64>) {
    let d = dir(name);
    let items: Vec<Item> = (0..20_000)
        .map(|i| Item {
            custom_id: format!("req-{i}"),
            method: "POST".into(),
            url: "/v1/chat/completions".into(),
            body: json!({"model": "m", "messages": []}),
            status: ItemState::Pending,
            attempts: 0,
            leased_until: None,
            leased_by: None,
            last_error: None,
        })
        .collect();
    let queue = SqliteQueue::open(d.join("state.db")).unwrap();
    queue.enqueue(&items).await.unwrap();
    let store = JsonlStore::new(d.join("out.jsonl"));
    let stop = Arc::new(AtomicBool::new(false));
    let run = BatchRun::new(queue, vec![worker.clone()], store)
        .with_config(RunConfig {
            probe_every: Duration::from_millis(20),
            ..RunConfig::default()
        })
        .with_shutdown(Arc::clone(&stop));
    let task = std::thread::spawn(move || {
        let totals = forge_core::runtime().block_on(run.run()).unwrap();
        let _ = std::fs::remove_dir_all(&d);
        totals.items_dead
    });
    (
        stop,
        tokio::task::spawn_blocking(move || task.join().unwrap()),
    )
}

/// Wait for something that is going to happen, however slow the machine is.
async fn until(what: &str, mut happened: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !happened() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn auto_finds_what_the_engine_runs_at_once() {
    let e = Engine::with_slots(100, 12).await;
    let w = HttpWorker::new(spec(&e).auto_concurrency()).unwrap();
    let (stop, run) = endless_run("auto", &w).await;
    until("the engine fills up", || {
        e.state.waiting.load(Ordering::SeqCst) > 0
    })
    .await;
    until("the window comes back to the cap", || {
        w.window().abs_diff(12) <= 1
    })
    .await;

    let mut windows = Vec::new();
    for _ in 0..150 {
        windows.push(w.window());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    windows.sort_unstable();
    let usual = windows[windows.len() / 2];
    assert!(usual.abs_diff(12) <= 2, "it stays there: {windows:?}");
    assert!(e.peak() <= 64, "nowhere near the default: {}", e.peak());

    stop.store(true, Ordering::SeqCst);
    assert_eq!(run.await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn yielding_leaves_the_engine_to_its_other_users_and_takes_it_back() {
    let e = Engine::with_slots(50, 16).await;
    let w = HttpWorker::new(spec(&e).concurrency(16).yield_floor(1)).unwrap();
    let (stop, run) = endless_run("yield", &w).await;
    until("the batch has the engine to itself", || e.peak() >= 12).await;
    assert_eq!(w.window(), 16, "and is not held back there");

    // Two people, each asking again as soon as they are answered.
    let gone = Arc::new(AtomicBool::new(false));
    let people: Vec<_> = (0..2)
        .map(|_| {
            let (gone, url) = (
                Arc::clone(&gone),
                format!("{}/v1/chat/completions", e.url()),
            );
            tokio::spawn(async move {
                let http = reqwest::Client::new();
                while !gone.load(Ordering::SeqCst) {
                    let sent = http.post(&url).body("{}").send().await;
                    assert!(sent.unwrap().status().is_success());
                }
            })
        })
        .collect();
    let in_engine = || e.state.inflight.load(Ordering::SeqCst);
    until("the batch gives way", || {
        w.window() == 1 && in_engine() <= 3
    })
    .await;
    for _ in 0..50 {
        assert!(in_engine() <= 3, "two people and one of the batch");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let served = e.served();
    until("the batch still moves", || e.served() > served + 50).await;

    gone.store(true, Ordering::SeqCst);
    for person in people {
        person.await.unwrap();
    }
    until("the batch takes the engine back", || w.window() == 16).await;

    stop.store(true, Ordering::SeqCst);
    assert_eq!(run.await.unwrap(), 0);
}

fn forge(name: &str, args: &[&str]) -> (i32, String) {
    let d = dir(name);
    std::fs::write(d.join("in.jsonl"), "").unwrap();
    let at = |f: &str| d.join(f).to_string_lossy().into_owned();
    let out = Command::new(env!("CARGO_BIN_EXE_forge"))
        .args(["run", "--input", &at("in.jsonl"), "--out", &at("out.jsonl")])
        .args(["--checkpoint", &at("ck.db")])
        .args(args)
        .output()
        .unwrap();
    assert!(!d.join("ck.db").exists() || out.status.success());
    let _ = std::fs::remove_dir_all(&d);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    (out.status.code().unwrap(), said)
}

#[test]
fn settings_that_could_not_work_are_refused_before_anything_is_written() {
    const GPU: &str = "http://127.0.0.1:1";
    for (args, why) in [
        (
            &[
                "--workers",
                GPU,
                "--concurrency",
                "auto",
                "--probe-secs",
                "0",
            ][..],
            "--probe-secs 0",
        ),
        (
            &["--workers", GPU, "--yield", "--probe-secs", "0"],
            "--probe-secs 0",
        ),
        (
            &[
                "--workers",
                "router:http://gw,openai-api:http://api",
                "--yield",
            ],
            "--yield has nothing to go by",
        ),
        (
            &["--workers", "sglang:http://gpu", "--engine-priority", "10"],
            "--engine-priority is for vLLM",
        ),
        // One engine under two names would give way to itself.
        (
            &["--workers", "http://gpu:1,http://gpu:1/v1", "--yield"],
            "w0 and w1 are the same endpoint",
        ),
        (
            &[
                "--workers",
                "http://gpu:1,http://gpu:1/v1",
                "--concurrency",
                "auto",
            ],
            "w0 and w1 are the same endpoint",
        ),
    ] {
        let (code, said) = forge("refused", args);
        assert_eq!(code, 3, "{args:?}: {said}");
        assert!(said.contains(why), "{args:?}: {said}");
    }
}

/// A restart script that says only `forge resume` must not quietly stop giving way.
#[tokio::test(flavor = "multi_thread")]
async fn resume_says_so_when_it_drops_what_the_run_was_told() {
    let e = Engine::with_slots(1, 4).await;
    let d = dir("dropped");
    let line = json!({"custom_id": "a", "method": "POST", "url": "/v1/chat/completions",
        "body": {"model": "m", "messages": []}});
    std::fs::write(d.join("in.jsonl"), format!("{line}\n")).unwrap();
    let at = |f: &str| d.join(f).to_string_lossy().into_owned();
    let (input, out, checkpoint, url) = (at("in.jsonl"), at("out.jsonl"), at("ck.db"), e.url());
    let forge = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_forge"))
            .args(args)
            .args(["--checkpoint", &checkpoint, "--workers", &url])
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(out.status.success(), "{args:?}: {said}");
        said
    };
    let run = ["run", "--input", &input, "--out", &out];
    let flags = ["--yield", "--yield-floor", "2", "--engine-priority", "7"];
    const DROPPED: &str = "this resume was not given";

    forge(&[&run[..], &flags[..]].concat());
    let said = forge(&["resume"]);
    assert!(said.contains(DROPPED), "{said}");
    assert!(said.contains("--yield --yield-floor 2"), "{said}");
    assert!(said.contains("--engine-priority 7"), "{said}");
    let said = forge(&["resume", "--yield"]);
    assert!(said.contains("--engine-priority 7"), "{said}");
    assert!(!said.contains("--yield-floor"), "{said}");
    let said = forge(&[&["resume"][..], &flags[..]].concat());
    assert!(!said.contains(DROPPED), "{said}");
    // The checkpoint describes the latest `run`, not the first.
    forge(&run);
    assert!(!forge(&["resume"]).contains(DROPPED));
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn one_hosted_api_under_two_keys_is_no_duplicate() {
    let fleet =
        "http://127.0.0.1:1,a=openai-api:http://127.0.0.1:2,b=openai-api:http://127.0.0.1:2";
    let (code, said) = forge("two-keys", &["--workers", fleet, "--concurrency", "auto"]);
    assert_ne!(code, 3, "{said}");
    assert!(said.contains("cannot read a queue on these"), "{said}");
}

#[test]
fn flags_that_mean_nothing_are_not_taken() {
    const GPU: &str = "http://127.0.0.1:1";
    for args in [
        // A floor without anything to give way to.
        &["--workers", GPU, "--yield-floor", "2"][..],
        &["--workers", GPU, "--yield", "--yield-floor", "0"],
        // Ahead of the people it is there to protect.
        &["--workers", GPU, "--engine-priority", "0"],
        &["--workers", GPU, "--concurrency", "lots"],
    ] {
        let (code, said) = forge("not-taken", args);
        assert_eq!(code, 2, "clap's usage error, for {args:?}: {said}");
    }
}
