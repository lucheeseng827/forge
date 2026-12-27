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
use serde_json::Value;

fn serve(name: &str, e: &Engine, concurrency: usize, ready_grace: Duration) -> BatchServer {
    let dir = std::env::temp_dir().join(format!("forge-batchfleet-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let retry = RetryPolicy {
        max_attempts: 5,
        base: Duration::from_millis(1),
        cap: Duration::from_millis(5),
    };
    let spec = WorkerSpec::new("w0", e.url(), EndpointKind::Chat).concurrency(concurrency);
    serve_batch(BatchConfig {
        bind: "127.0.0.1:0".into(),
        data_dir: dir,
        api_key: None,
        fleet: HttpFleet::new(vec![spec], retry, ResponseCheck::Any).unwrap(),
        run_config: RunConfig {
            poll_interval: Duration::from_millis(10),
            probe_every: Duration::from_millis(50),
            ready_grace,
            retry,
            ..RunConfig::default()
        },
        threads: 2,
    })
    .unwrap()
}

async fn submit(server: &BatchServer, n: usize) -> String {
    let http = reqwest::Client::new();
    let base = server.base_url();
    let body = (0..n)
        .map(|i| {
            serde_json::json!({
                "custom_id": format!("req-{i}"), "method": "POST",
                "url": "/v1/chat/completions", "body": {"model": "m", "messages": []}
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
    let batch: Value = http
        .post(format!("{base}/v1/batches"))
        .json(&serde_json::json!({
            "input_file_id": file["id"], "endpoint": "/v1/chat/completions",
            "completion_window": "24h",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    batch["id"].as_str().unwrap().to_string()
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
