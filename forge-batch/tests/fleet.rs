//! Batches share GPUs, and a served batch outlives an outage.
//!
//! Real `HttpFleet`, real sockets, and an engine that can be killed: the properties here
//! live in the seam between batches and in connections, where an in-process mock worker
//! has neither.

#[path = "../../forge-cli/tests/support/engine.rs"]
mod engine;

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use engine::Engine;
use forge_batch::{serve_batch, BatchConfig, BatchServer, HttpFleet};
use forge_core::{EndpointKind, ResponseCheck, RetryPolicy, RunConfig, WorkerSpec};
use serde_json::{json, Value};

fn serve(name: &str, e: &Engine, concurrency: usize, ready_grace: Duration) -> BatchServer {
    serve_on(name, &[e], concurrency, ready_grace)
}

fn serve_on(
    name: &str,
    engines: &[&Engine],
    concurrency: usize,
    ready_grace: Duration,
) -> BatchServer {
    let specs = engines.iter().enumerate().map(|(i, e)| {
        WorkerSpec::new(format!("w{i}"), e.url(), EndpointKind::Chat).concurrency(concurrency)
    });
    let cfg = config(&dir(name), specs.collect(), ready_grace);
    serve_batch(cfg).unwrap()
}

fn dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("forge-batchfleet-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn config(
    dir: &std::path::Path,
    specs: Vec<WorkerSpec>,
    ready_grace: Duration,
) -> BatchConfig<HttpFleet> {
    let retry = RetryPolicy {
        max_attempts: 5,
        base: Duration::from_millis(1),
        cap: Duration::from_millis(5),
    };
    BatchConfig {
        bind: "127.0.0.1:0".into(),
        data_dir: dir.to_path_buf(),
        api_key: None,
        fleet: HttpFleet::new(specs, retry, ResponseCheck::Any).unwrap(),
        run_config: RunConfig {
            poll_interval: Duration::from_millis(10),
            probe_every: Duration::from_millis(50),
            ready_grace,
            retry,
            ..RunConfig::default()
        },
        threads: 2,
        finished: None,
        enforce_completion_window: false,
        zones: Vec::new(),
        retention: None,
    }
}

async fn submit(server: &BatchServer, n: usize) -> String {
    submit_naming(server, "m", n).await
}

async fn submit_naming(server: &BatchServer, model: &str, n: usize) -> String {
    let batch = submit_with(server, model, n, Value::Null).await;
    batch["id"].as_str().unwrap().to_string()
}

/// What the server says to a batch with this `metadata`.
async fn submit_with(server: &BatchServer, model: &str, n: usize, metadata: Value) -> Value {
    let http = reqwest::Client::new();
    let base = server.base_url();
    let body = (0..n)
        .map(|i| {
            serde_json::json!({
                "custom_id": format!("req-{i}"), "method": "POST",
                "url": "/v1/chat/completions", "body": {"model": model, "messages": []}
            })
            .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let file: Value = http
        .post(format!("{base}/v1/files?filename=in.jsonl"))
        .body(body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    http.post(format!("{base}/v1/batches"))
        .json(&serde_json::json!({
            "input_file_id": file["id"], "endpoint": "/v1/chat/completions",
            "completion_window": "24h", "metadata": metadata,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn get(server: &BatchServer, id: &str) -> Value {
    reqwest::get(format!("{}/v1/batches/{id}", server.base_url()))
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn finished(server: &BatchServer, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let b = get(server, id).await;
        if b["status"] != "in_progress" {
            return b;
        }
        assert!(Instant::now() < deadline, "never finished: {b}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn assert_all_done(b: &Value, n: u64) {
    assert_eq!(b["status"], "completed", "{b}");
    assert_eq!(b["request_counts"]["completed"], n, "{b}");
    assert_eq!(b["request_counts"]["failed"], 0, "{b}");
}

/// `--concurrency` is documented as the engine's own cap. Each batch used to bring its
/// own limiter, so it was really the cap *per batch* and three batches meant three times
/// the load.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_batches_together_stay_inside_one_engines_cap() {
    // Every request is held open, so what is in flight is everything forge will send.
    let e = Engine::start(600_000).await;
    let server = serve("share", &e, 4, Duration::from_secs(5));
    let ids = [
        submit(&server, 60).await,
        submit(&server, 60).await,
        submit(&server, 60).await,
    ];
    let deadline = Instant::now() + Duration::from_secs(20);
    for id in &ids {
        while get(&server, id).await["request_counts"]["total"] != 60 {
            assert!(Instant::now() < deadline, "batch {id} never loaded");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    while e.peak() < 4 {
        assert!(Instant::now() < deadline, "the cap was never reached");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // All three have work and the engine is full. Time enough for a fifth to show up.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(e.peak(), 4, "the cap is the GPU's, not each batch's");

    e.state.delay_ms.store(1, Ordering::SeqCst);
    for id in &ids {
        assert_all_done(&finished(&server, id).await, 60);
    }
    assert_eq!(e.peak(), 4, "nor once they are flowing");
    server.shutdown();
}

/// Each batch has its own runtime, and a pooled connection is driven by the runtime that
/// opened it. If batches shared one HTTP client, a long batch would pick up connections a
/// short one opened, and lose the requests on them the moment the short one finished and
/// its runtime went away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_finishing_does_not_cut_off_requests_of_the_ones_still_running() {
    let e = Engine::start(20).await;
    let server = serve("overlap", &e, 8, Duration::from_secs(5));
    // Five seconds of work at the least, so it outlasts the short ones on any machine:
    // they wait on the same engine, and slow down with it.
    let long = submit(&server, 2000).await;
    for _ in 0..6 {
        let id = submit(&server, 8).await;
        assert_all_done(&finished(&server, &id).await, 8);
    }
    let b = get(&server, &long).await;
    assert_eq!(
        b["status"], "in_progress",
        "no overlap, nothing proven: {b}"
    );
    e.state.delay_ms.store(0, Ordering::SeqCst); // made its point; let it finish
    assert_all_done(&finished(&server, &long).await, 2000);
    assert_eq!(
        e.state.requests.load(Ordering::SeqCst),
        2000 + 6 * 8,
        "one request per item: none was cut off and sent again"
    );
    server.shutdown();
}

/// The engine reboots for longer than the grace. The batch used to be charged for it one
/// way or another; now it waits, because nobody is awake to submit it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_waits_out_an_outage_longer_than_the_ready_grace() {
    let mut e = Engine::start(10).await;
    let server = serve("outage", &e, 4, Duration::from_millis(100));
    let id = submit(&server, 120).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while e.served() < 20 {
        assert!(Instant::now() < deadline, "no progress");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    e.kill().await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(get(&server, &id).await["status"], "in_progress");
    e.revive().await;
    assert_all_done(&finished(&server, &id).await, 120);
    server.shutdown();
}

/// …but a fleet that never answered at all is a mistake to report, not an outage to wait
/// out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fleet_that_was_never_there_still_fails_the_batch() {
    let mut e = Engine::start(1).await;
    e.kill().await;
    let server = serve("never", &e, 4, Duration::from_millis(100));
    let id = submit(&server, 5).await;
    let b = finished(&server, &id).await;
    assert_eq!(b["status"], "failed", "{b}");
    server.shutdown();
}

/// …and neither is a batch for the one GPU that is down, in a fleet that works. It may name
/// nothing else, and so have nothing finished to show for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_whose_only_worker_is_down_waits_for_it() {
    let up = Engine::serving(&["a"], 1).await;
    let mut down = Engine::serving(&["b"], 1).await;
    down.kill().await;
    let server = serve_on("onedown", &[&up, &down], 4, Duration::from_millis(100));
    let id = submit_naming(&server, "b", 5).await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let b = get(&server, &id).await;
    assert_eq!(b["status"], "in_progress", "{b}");
    assert_all_done(
        &finished(&server, &submit_naming(&server, "a", 5).await).await,
        5,
    );
    down.revive().await;
    assert_all_done(&finished(&server, &id).await, 5);
    assert_eq!((up.served(), down.served()), (5, 5));
    server.shutdown();
}

/// The wait for a fleet to come back must not outlive the client's interest in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_waiting_out_an_outage_can_still_be_cancelled() {
    let mut e = Engine::start(10).await;
    let server = serve("cancelwait", &e, 4, Duration::from_millis(50));
    let id = submit(&server, 200).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while e.served() < 10 {
        assert!(Instant::now() < deadline, "no progress");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    e.kill().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    reqwest::Client::new()
        .post(format!("{}/v1/batches/{id}/cancel", server.base_url()))
        .send()
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while get(&server, &id).await["status"] != "cancelled" {
        assert!(Instant::now() < deadline, "the cancel never landed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    server.shutdown();
}

/// Polling starts the moment a batch exists and stops the moment it says `completed`, so
/// neither edge may lie. A first poll that raced the batch's own opening of its
/// checkpoint could fail the batch outright, and a last one could pair `completed` with
/// the counts from just before it (rarely enough that the unit test on
/// `read_consistent` is what pins it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn polling_without_pause_neither_breaks_a_batch_nor_sees_it_half_finished() {
    let e = Engine::start(0).await;
    let server = serve("poll", &e, 4, Duration::from_secs(5));
    for _ in 0..40 {
        let id = submit(&server, 4).await;
        let last = loop {
            let b = get(&server, &id).await;
            if b["status"] != "in_progress" {
                break b;
            }
        };
        assert_all_done(&last, 4);
    }
    server.shutdown();
}

async fn until(what: &str, f: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A long batch has the engine to itself, until one that is urgent comes. That one is not
/// asked to wait for the other's end.
///
/// Counted at the engine, from the urgent one's first request to its last: how long it takes
/// to start, and to be seen to have ended, is up to how busy the machine is. So is whether
/// its next item is there when a slot comes free, which is why requests are not short here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_urgent_batch_goes_ahead_of_one_that_is_running() {
    let e = Engine::start(100).await;
    let server = serve("priority", &e, 2, Duration::from_secs(5));
    let with = |priority: &str| json!({ "forge_priority": priority });
    let long = submit_with(&server, "long", 300, with("low")).await;
    until("the long one to run", || e.served() >= 4).await;
    let urgent = submit_with(&server, "urgent", 30, with("high")).await;
    let urgent = finished(&server, urgent["id"].as_str().unwrap()).await;
    assert_all_done(&urgent, 30);

    let asked = e.state.asked_for.lock().unwrap().clone();
    let is_urgent = |model: &String| model == "urgent";
    let first = asked.iter().position(is_urgent).unwrap();
    let last = asked.iter().rposition(is_urgent).unwrap();
    assert!(last + 1 < asked.len(), "the long one was still there");
    let others = last + 1 - first - 30;
    // As many as the urgent one's 30, if they had the same share.
    assert!(others <= 10, "{others} of the other, meanwhile: {asked:?}");

    e.state.delay_ms.store(0, Ordering::SeqCst);
    assert_all_done(&finished(&server, long["id"].as_str().unwrap()).await, 300);
    server.shutdown();
}

fn in_zone(id: &str, e: &Engine, zone: Option<&str>) -> WorkerSpec {
    let mut spec = WorkerSpec::new(id, e.url(), EndpointKind::Chat).concurrency(2);
    spec.zone = zone.map(str::to_string);
    spec
}

/// A batch that has to stay in a place stays there: when it is slow there, and when nothing
/// there works, and there are idle workers elsewhere all the while.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_does_not_leave_its_zone() {
    let mut eu = Engine::start(20).await;
    let (us, unsaid) = (Engine::start(0).await, Engine::start(0).await);
    let fleet = || {
        vec![
            in_zone("us1", &us, Some("us")),
            in_zone("eu1", &eu, Some("eu")),
            in_zone("w2", &unsaid, None),
        ]
    };
    let dir = dir("zone");
    let server = serve_batch(config(&dir, fleet(), Duration::from_millis(200))).unwrap();
    let elsewhere = |us: &Engine, unsaid: &Engine| us.served() + unsaid.served();

    let batch = submit_with(&server, "m", 60, json!({"forge_zone": "eu"})).await;
    let id = batch["id"].as_str().unwrap().to_string();
    until("the batch to run", || eu.served() >= 5).await;
    eu.kill().await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(get(&server, &id).await["status"], "in_progress");
    assert_eq!(elsewhere(&us, &unsaid), 0);

    // Not when the server comes back without a worker there, either.
    server.shutdown();
    let without = vec![
        in_zone("us1", &us, Some("us")),
        in_zone("w2", &unsaid, None),
    ];
    let server = serve_batch(config(&dir, without, Duration::from_millis(200))).unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(get(&server, &id).await["status"], "in_progress");
    assert_eq!(elsewhere(&us, &unsaid), 0);
    server.shutdown();

    eu.revive().await;
    let fleet = vec![
        in_zone("us1", &us, Some("us")),
        in_zone("eu1", &eu, Some("eu")),
    ];
    let server = serve_batch(config(&dir, fleet, Duration::from_secs(5))).unwrap();
    let batch = finished(&server, &id).await;
    assert_all_done(&batch, 60);
    assert_eq!(elsewhere(&us, &unsaid), 0);
    let file = batch["output_file_id"].as_str().unwrap();
    let url = format!("{}/v1/files/{file}/content", server.base_url());
    let output = reqwest::get(url).await.unwrap().text().await.unwrap();
    for line in output.lines() {
        let line: Value = serde_json::from_str(line).unwrap();
        assert_eq!(line["forge"], json!({"worker": "eu1", "zone": "eu"}));
    }
    server.shutdown();
}

/// The operator can say where the batches go that do not say it themselves, and that holds
/// for one that was already there. A zone without a worker is refused with the ones that have
/// some: at the start for the operator, and with a 400 for a client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_that_names_no_zone_goes_where_the_server_says() {
    let (eu, us) = (Engine::start(5).await, Engine::start(200).await);
    let fleet = || {
        vec![
            in_zone("eu1", &eu, Some("eu")),
            in_zone("us1", &us, Some("us")),
        ]
    };
    let dir = dir("zone-default");
    let grace = Duration::from_secs(5);
    let mut elsewhere = config(&dir, fleet(), grace);
    elsewhere.zones = vec!["uk".into()];
    let Err(why) = serve_batch(elsewhere) else {
        panic!("started for a zone it has no worker in");
    };
    assert!(why.to_string().contains("eu, us"), "{why}");

    let mut first = config(&dir, vec![in_zone("us1", &us, Some("us"))], grace);
    // What it has in flight when it stops is given out again once the lease is over.
    first.run_config.lease_for = Duration::from_secs(1);
    first.run_config.lease_max = Duration::from_secs(1);
    let server = serve_batch(first).unwrap();
    let early = submit(&server, 20).await;
    until("the batch to run", || us.peak() > 0).await;
    server.shutdown();
    let before = us.state.requests.load(Ordering::SeqCst);

    let mut cfg = config(&dir, fleet(), grace);
    cfg.zones = vec!["eu".into()];
    let server = serve_batch(cfg).unwrap();
    let plain = submit(&server, 20).await;
    for id in [&early, &plain] {
        assert_all_done(&finished(&server, id).await, 20);
    }
    assert_eq!(us.state.requests.load(Ordering::SeqCst), before);

    let there = submit_with(&server, "m", 2, json!({"forge_zone": "us"})).await;
    assert_all_done(&finished(&server, there["id"].as_str().unwrap()).await, 2);
    assert_eq!(us.state.requests.load(Ordering::SeqCst), before + 2);
    let refused = submit_with(&server, "m", 2, json!({"forge_zone": "eu,uk"})).await;
    let why = refused["error"]["message"].as_str().unwrap();
    assert!(why.contains("\"uk\"") && why.contains("eu, us"), "{why}");
    server.shutdown();
}

/// The endpoint is fine, so the batch is no sign of a wrong `--workers`: it is for tomorrow.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_that_comes_when_the_days_budget_is_spent_waits_for_the_next_day() {
    let e = Engine::start(1).await;
    let mut spec = WorkerSpec::new("w0", e.url(), EndpointKind::Chat).concurrency(4);
    spec.daily_requests = Some(3);
    let grace = Duration::from_millis(100);
    let server = serve_batch(config(&dir("spent"), vec![spec], grace)).unwrap();
    assert_all_done(&finished(&server, &submit(&server, 3).await).await, 3);

    let id = submit(&server, 2).await;
    tokio::time::sleep(grace * 6).await;
    let b = get(&server, &id).await;
    assert_eq!(b["status"], "in_progress", "{b}");
    assert_eq!(b["request_counts"]["completed"], 0, "{b}");
}
