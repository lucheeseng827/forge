//! The fleet is real: workers die, come back, and struggle while a run is under way,
//! and the dispatcher has to schedule around that instead of charging it to the items.
//!
//! The bug these pin down was reproduced on 2026-12-26. Readiness was written only by
//! `probe()`, which ran at start and when *no* worker was ready, so an engine that died
//! mid-run stayed ready for the rest of it and every item leased to it was quarantined
//! as poison. Two engines, 8,000 items, one engine killed five seconds in: 46 good
//! items dead-lettered, and still climbing when the run ended.

#[path = "support/engine.rs"]
mod engine;

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use engine::Engine;
use forge_core::{
    BatchRun, EndpointKind, Item, ItemState, JobTotals, Queue, RetryPolicy, RunConfig, WorkerSpec,
};
use forge_queue::SqliteQueue;
use forge_store::JsonlStore;
use forge_worker::HttpWorker;
use serde_json::json;

const RETRY: RetryPolicy = RetryPolicy {
    max_attempts: 5,
    base: Duration::from_millis(1),
    cap: Duration::from_millis(5),
};

fn item(i: usize) -> Item {
    Item {
        custom_id: format!("req-{i}"),
        method: "POST".into(),
        url: "/v1/chat/completions".into(),
        body: json!({"model": "m", "messages": []}),
        status: ItemState::Pending,
        attempts: 0,
        leased_until: None,
        leased_by: None,
        last_error: None,
    }
}

fn cfg() -> RunConfig {
    RunConfig {
        // Long leases: an item that comes back does so because the run RETURNED it,
        // never because its lease quietly expired under the test.
        lease_for: Duration::from_secs(300),
        lease_max: Duration::from_secs(300),
        poll_interval: Duration::from_millis(10),
        ready_grace: Duration::from_secs(10),
        retry: RETRY,
        ..RunConfig::default()
    }
}

fn worker(id: &str, e: &Engine, concurrency: usize) -> HttpWorker {
    HttpWorker::new(WorkerSpec::new(id, e.url(), EndpointKind::Chat).concurrency(concurrency))
        .unwrap()
        .with_retry(RETRY)
}

fn dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("forge-fleet-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn queue_of(d: &std::path::Path, items: &[Item]) -> SqliteQueue {
    let q = SqliteQueue::open(d.join("state.db")).unwrap();
    q.enqueue(items).await.unwrap();
    q
}

fn result_ids(d: &std::path::Path) -> Vec<String> {
    let mut ids: Vec<String> = std::fs::read_to_string(d.join("out.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|l| {
            serde_json::from_str::<serde_json::Value>(l).unwrap()["custom_id"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    ids.sort();
    ids
}

/// Every item done, none quarantined, and exactly one result line each.
fn assert_clean(d: &std::path::Path, totals: &JobTotals, n: usize) {
    assert_eq!(
        (totals.items_done, totals.items_dead),
        (n as u64, 0),
        "a dead engine is the engine's failure, not the items'"
    );
    let ids = result_ids(d);
    let mut unique = ids.clone();
    unique.dedup();
    assert_eq!(ids.len(), n, "one result line per item");
    assert_eq!(unique.len(), n, "and no duplicates");
}

async fn until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_dies_mid_run_costs_no_items() {
    let d = dir("dies");
    let n = 600;
    let survivor = Engine::start(10).await;
    let mut victim = Engine::start(10).await;
    let q = queue_of(&d, &(0..n).map(item).collect::<Vec<_>>()).await;

    let run = BatchRun::new(
        q,
        vec![worker("w0", &survivor, 8), worker("w1", &victim, 8)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(cfg());
    let (totals, ()) = tokio::join!(run.run(), async {
        let st = std::sync::Arc::clone(&victim.state);
        until("the victim to serve some items", || {
            st.served.load(Ordering::SeqCst) >= 40
        })
        .await;
        victim.kill().await;
    });
    assert_clean(&d, &totals.unwrap(), n);
    let _ = std::fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_comes_back_is_given_work_again() {
    let d = dir("revives");
    let n = 900;
    let survivor = Engine::start(20).await;
    let mut victim = Engine::start(20).await;
    let q = queue_of(&d, &(0..n).map(item).collect::<Vec<_>>()).await;

    let run = BatchRun::new(
        q,
        vec![worker("w0", &survivor, 4), worker("w1", &victim, 4)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(RunConfig {
        probe_every: Duration::from_millis(50),
        ..cfg()
    });
    let (totals, at_revival) = tokio::join!(run.run(), async {
        let st = std::sync::Arc::clone(&victim.state);
        until("the victim to serve some items", || {
            st.served.load(Ordering::SeqCst) >= 20
        })
        .await;
        victim.kill().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let before = victim.served();
        victim.revive().await;
        before
    });
    assert_clean(&d, &totals.unwrap(), n);
    assert!(
        victim.served() > at_revival + 50,
        "a revived worker must be scheduled onto again, near its old share \
         (served {} before it came back, {} in all)",
        at_revival,
        victim.served()
    );
    let _ = std::fs::remove_dir_all(&d);
}

/// Recovery must not wait for a completion. With the only other worker deep in a long
/// generation there is none to wait for, and that is when the extra GPU matters most.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovered_worker_starts_at_once_even_when_the_rest_of_the_fleet_is_busy() {
    let d = dir("wakes");
    let slow = Engine::start(600_000).await; // held until released below
    let mut other = Engine::start(5).await;
    other.kill().await;
    let q = queue_of(&d, &(0..40).map(item).collect::<Vec<_>>()).await;

    let run = BatchRun::new(
        q,
        vec![worker("slow", &slow, 1), worker("other", &other, 2)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(RunConfig {
        probe_every: Duration::from_millis(20),
        ..cfg()
    });
    let (totals, ()) = tokio::join!(run.run(), async {
        let st = std::sync::Arc::clone(&slow.state);
        until("the slow engine to be busy", || {
            st.inflight.load(Ordering::SeqCst) == 1
        })
        .await;
        other.revive().await;
        let served = std::sync::Arc::clone(&other.state);
        until("the recovered engine to be used", || {
            served.served.load(Ordering::SeqCst) >= 10
        })
        .await;
        assert_eq!(
            slow.served(),
            0,
            "it had to be used before the long generation ended, not after"
        );
        slow.state.delay_ms.store(0, Ordering::SeqCst);
    });
    assert_clean(&d, &totals.unwrap(), 40);
    let _ = std::fs::remove_dir_all(&d);
}

/// The other half of "the worker's failure is not the item's": an item that really does
/// take the engine down has to stop somewhere, or it circulates for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_that_kills_every_worker_it_touches_is_quarantined() {
    let d = dir("poison");
    let e = Engine::start(5).await;
    e.state.poison_downtime_ms.store(40, Ordering::SeqCst);
    let mut items: Vec<Item> = (0..20).map(item).collect();
    items[0].body = json!({"model": "m", "messages": [{"role": "user", "content": "poison"}]});
    let q = queue_of(&d, &items).await;

    let run = BatchRun::new(
        q,
        vec![worker("w0", &e, 1)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(RunConfig {
        probe_every: Duration::from_millis(20),
        ..cfg()
    });
    let totals = tokio::time::timeout(Duration::from_secs(20), run.run())
        .await
        .expect("the poison item must not circulate for ever")
        .unwrap();
    assert_eq!((totals.items_done, totals.items_dead), (19, 1));

    let dead = std::fs::read_to_string(d.join("out.jsonl.dead.jsonl")).unwrap();
    assert!(dead.contains("req-0"), "the poison item, by name: {dead}");
    assert!(
        dead.contains("gave up after 5 lease(s)"),
        "and says it was the leases that ran out, not one worker's retries: {dead}"
    );
    let _ = std::fs::remove_dir_all(&d);
}

/// Hands every item back `outages` times without having sent it, then behaves: an engine
/// that keeps going down while items wait their turn.
struct Flapping {
    spec: WorkerSpec,
    outages: std::sync::atomic::AtomicUsize,
}

impl forge_core::Worker for Flapping {
    fn spec(&self) -> &WorkerSpec {
        &self.spec
    }
    fn is_ready(&self) -> bool {
        true
    }
    async fn submit(&self, item: &Item) -> Result<forge_core::ItemResult, forge_core::ForgeError> {
        // One slot, so nothing races this load and store.
        let left = self.outages.load(Ordering::SeqCst);
        if left > 0 {
            self.outages.store(left - 1, Ordering::SeqCst);
            return Err(forge_core::ForgeError::WorkerUnavailable {
                reason: "went down first".into(),
                item_sent: false,
            });
        }
        Ok(ok_result(item, "flapping"))
    }
}

/// Being next in line when an engine dies is not evidence. An item that was never sent
/// is no suspect, however many times that happens to it.
#[tokio::test]
async fn an_item_that_was_never_sent_is_never_quarantined() {
    let d = dir("unsent");
    let q = queue_of(&d, &[item(0)]).await;
    let w = Flapping {
        spec: WorkerSpec::new("w", "http://unused", EndpointKind::Chat).concurrency(1),
        outages: 12.into(), // against a budget of 5 leases
    };
    let totals = BatchRun::new(q, vec![w], JsonlStore::new(d.join("out.jsonl")))
        .with_config(cfg())
        .run()
        .await
        .unwrap();
    assert_clean(&d, &totals, 1);
    let _ = std::fs::remove_dir_all(&d);
}

/// vLLM's failure shape: the engine core is gone, the API in front of it still answers,
/// with 500s, and only `/health` tells the truth.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_from_an_engine_failing_its_health_check_are_not_the_items_fault() {
    let d = dir("deadcore");
    let n = 300;
    let survivor = Engine::start(10).await;
    let hollow = Engine::start(10).await;
    let q = queue_of(&d, &(0..n).map(item).collect::<Vec<_>>()).await;

    let run = BatchRun::new(
        q,
        vec![worker("w0", &survivor, 8), worker("w1", &hollow, 8)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(cfg());
    let (totals, ()) = tokio::join!(run.run(), async {
        until("some progress", || hollow.served() >= 20).await;
        hollow.state.sick.store(true, Ordering::SeqCst);
        hollow.state.erroring.store(true, Ordering::SeqCst);
    });
    assert_clean(&d, &totals.unwrap(), n);
    let _ = std::fs::remove_dir_all(&d);
}

/// …but a 500 from an engine that is otherwise fine still quarantines the item. Without
/// this the rule above would be a way to never dead-letter anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_from_a_healthy_engine_still_dead_letter() {
    let d = dir("honest500");
    let e = Engine::start(1).await;
    e.state.erroring.store(true, Ordering::SeqCst);
    let q = queue_of(&d, &(0..3).map(item).collect::<Vec<_>>()).await;
    let totals = BatchRun::new(
        q,
        vec![worker("w0", &e, 2)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(cfg())
    .run()
    .await
    .unwrap();
    assert_eq!((totals.items_done, totals.items_dead), (0, 3));
    let _ = std::fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn losing_the_whole_fleet_loses_no_items_and_a_resume_finishes() {
    let d = dir("allgone");
    let n = 200;
    let mut e = Engine::start(10).await;
    let q = queue_of(&d, &(0..n).map(item).collect::<Vec<_>>()).await;

    let run = BatchRun::new(
        q,
        vec![worker("w0", &e, 8)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(RunConfig {
        ready_grace: Duration::from_millis(300),
        ..cfg()
    });
    let (outcome, ()) = tokio::join!(run.run(), async {
        let st = std::sync::Arc::clone(&e.state);
        until("some progress", || st.served.load(Ordering::SeqCst) >= 30).await;
        e.kill().await;
    });
    let err = outcome.expect_err("with no fleet left the run must stop, not spin");
    assert!(
        matches!(err, forge_core::ForgeError::WorkerUnavailable { .. }),
        "and say why: {err}"
    );
    let counts = run.queue().counts().await.unwrap();
    assert_eq!(counts.dead, 0, "nothing quarantined");
    assert_eq!(counts.leased, 0, "nothing stranded behind a lease");
    assert!(counts.pending > 0);
    drop(run);

    e.revive().await;
    let totals = BatchRun::new(
        SqliteQueue::open(d.join("state.db")).unwrap(),
        vec![worker("w0", &e, 8)],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(cfg())
    .run()
    .await
    .unwrap();
    assert_clean(&d, &totals, n);
    let _ = std::fs::remove_dir_all(&d);
}

// ── what the dispatcher does with what it knows ──

fn ok_result(item: &Item, worker_id: &str) -> forge_core::ItemResult {
    forge_core::ItemResult {
        custom_id: item.custom_id.clone(),
        response: Some(forge_core::ItemResponse {
            status_code: 200,
            request_id: None,
            body: json!({"ok": true}),
        }),
        error: None,
        usage: Default::default(),
        worker_id: worker_id.to_string(),
        zone: None,
        latency_ms: 0,
        attempt: item.attempts,
        completed_at: 0,
    }
}

/// A worker whose window, load and probe speed the test controls.
struct Dial {
    spec: WorkerSpec,
    window: usize,
    delay: Duration,
    probe_delay: Duration,
    probes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    served: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    served_during_a_probe: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    held: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    held_peak: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl Dial {
    fn new(id: &str, declared: usize, window: usize, delay_ms: u64) -> Self {
        Self {
            spec: WorkerSpec::new(id, "http://unused", EndpointKind::Chat).concurrency(declared),
            window,
            delay: Duration::from_millis(delay_ms),
            probe_delay: Duration::ZERO,
            probes: Default::default(),
            served: Default::default(),
            served_during_a_probe: Default::default(),
            held: Default::default(),
            held_peak: Default::default(),
        }
    }
}

impl forge_core::Worker for Dial {
    fn spec(&self) -> &WorkerSpec {
        &self.spec
    }
    fn is_ready(&self) -> bool {
        true
    }
    fn window(&self) -> usize {
        self.window
    }
    async fn probe(&self) -> bool {
        // The first probe is the start-up one, which the run rightly waits for.
        if self.probes.fetch_add(1, Ordering::SeqCst) > 0 {
            let before = self.served.load(Ordering::SeqCst);
            tokio::time::sleep(self.probe_delay).await;
            let during = self.served.load(Ordering::SeqCst) - before;
            self.served_during_a_probe
                .fetch_max(during, Ordering::SeqCst);
        }
        true
    }
    async fn submit(&self, item: &Item) -> Result<forge_core::ItemResult, forge_core::ForgeError> {
        let now = self.held.fetch_add(1, Ordering::SeqCst) + 1;
        self.held_peak.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        self.held.fetch_sub(1, Ordering::SeqCst);
        self.served.fetch_add(1, Ordering::SeqCst);
        Ok(ok_result(item, &self.spec.worker_id))
    }
}

/// A worker that declared 64 slots and has backed off to 2 may be handed 2 items. It
/// used to be handed 64, and the other 62 waited behind its limiter while a free worker
/// next to it had nothing to do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_has_backed_off_does_not_hoard_leases() {
    let d = dir("hoard");
    let q = queue_of(&d, &(0..200).map(item).collect::<Vec<_>>()).await;
    let struggling = Dial::new("slow", 64, 2, 20);
    let healthy = Dial::new("fast", 8, 8, 5);
    let (slow_peak, fast_peak) = (
        std::sync::Arc::clone(&struggling.held_peak),
        std::sync::Arc::clone(&healthy.held_peak),
    );
    let totals = BatchRun::new(
        q,
        vec![struggling, healthy],
        JsonlStore::new(d.join("out.jsonl")),
    )
    .with_config(cfg())
    .run()
    .await
    .unwrap();
    assert_clean(&d, &totals, 200);
    assert_eq!(slow_peak.load(Ordering::SeqCst), 2, "leased to its window");
    assert_eq!(fast_peak.load(Ordering::SeqCst), 8);
    let _ = std::fs::remove_dir_all(&d);
}

/// Readiness and queue depth are only as good as the last look. There used to be one
/// look, at the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_fleet_is_reprobed_while_the_run_works_and_a_slow_probe_does_not_hold_it_up() {
    let d = dir("reprobe");
    let q = queue_of(&d, &(0..200).map(item).collect::<Vec<_>>()).await;
    let mut w = Dial::new("w", 4, 4, 5);
    w.probe_delay = Duration::from_millis(100);
    let probes = std::sync::Arc::clone(&w.probes);
    let during = std::sync::Arc::clone(&w.served_during_a_probe);

    let totals = BatchRun::new(q, vec![w], JsonlStore::new(d.join("out.jsonl")))
        .with_config(RunConfig {
            probe_every: Duration::from_millis(10),
            ..cfg()
        })
        .run()
        .await
        .unwrap();
    assert_clean(&d, &totals, 200);
    assert!(
        probes.load(Ordering::SeqCst) >= 3,
        "one start-up probe and nothing after is the old behaviour"
    );
    // The in-flight futures only move while the loop polls them, so a probe awaited
    // inside the loop would finish exactly none.
    assert!(
        during.load(Ordering::SeqCst) > 0,
        "items must keep finishing while a probe is out"
    );
    let _ = std::fs::remove_dir_all(&d);
}

/// The run of 20 items on an engine that does one at a time and takes 100 ms for each, with
/// a fast one in reserve. How many each has done, and how long it took.
async fn with_a_reserve(name: &str, due_in: Option<Duration>) -> (usize, usize) {
    let (own, spare) = (Engine::start(100).await, Engine::start(10).await);
    let d = dir(name);
    let items: Vec<Item> = (0..20).map(item).collect();
    let reserve = WorkerSpec::new("spare", spare.url(), EndpointKind::Chat).concurrency(8);
    let workers = vec![
        worker("own", &own, 1),
        HttpWorker::new(reserve.reserve()).unwrap(),
    ];
    let store = JsonlStore::new(d.join("out.jsonl"));
    let mut run = BatchRun::new(queue_of(&d, &items).await, workers, store).with_config(cfg());
    if let Some(d) = due_in {
        run = run.with_deadline(forge_core::now_ms() + d.as_millis() as i64);
    }
    let totals = run.run().await.unwrap();
    assert_clean(&d, &totals, 20);
    let _ = std::fs::remove_dir_all(&d);
    (own.served(), spare.served())
}

/// On its own the first engine needs two seconds. The reserve costs money: it is used if that
/// is too long, for what is too much, and otherwise not at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reserve_is_given_only_what_the_others_will_not_finish_in_time() {
    let (enough, tight, none) = tokio::join!(
        with_a_reserve("reserve-enough", Some(Duration::from_secs(120))),
        with_a_reserve("reserve-tight", Some(Duration::from_secs(1))),
        with_a_reserve("reserve-none", None),
    );
    assert_eq!(enough, (20, 0));
    assert_eq!(none, (20, 0));
    let (own, spare) = tight;
    assert!(spare >= 5, "too late without it: {tight:?}");
    assert!(own >= 2, "the first goes on working: {tight:?}");
}

/// The others are not only slow, they are gone. That is what a reserve is for, too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reserve_takes_over_when_nothing_else_is_up() {
    let (mut own, spare) = (Engine::start(10).await, Engine::start(10).await);
    let d = dir("reserve-alone");
    let items: Vec<Item> = (0..10).map(item).collect();
    let reserve = WorkerSpec::new("spare", spare.url(), EndpointKind::Chat).reserve();
    let workers = vec![worker("own", &own, 1), HttpWorker::new(reserve).unwrap()];
    own.kill().await;
    let store = JsonlStore::new(d.join("out.jsonl"));
    // The reserve waits to see how the others do. That is longer than a run waits for a fleet
    // of which nothing is up, and here something is.
    let cfg = RunConfig {
        ready_grace: Duration::from_millis(50),
        ..cfg()
    };
    let totals = BatchRun::new(queue_of(&d, &items).await, workers, store)
        .with_config(cfg)
        .with_deadline(forge_core::now_ms() + 2_000)
        .run()
        .await
        .unwrap();
    assert_clean(&d, &totals, 10);
    assert_eq!(spare.served(), 10);
    let _ = std::fs::remove_dir_all(&d);
}

/// Then it may not have what the others may, and nobody else is up: the run has to say so, as
/// it does when nothing is up at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_deadline_a_reserve_is_nothing_to_wait_for() {
    for models in [&["m"][..], &[]] {
        let start = || async {
            match models {
                [] => Engine::start(1).await,
                _ => Engine::serving(models, 1).await,
            }
        };
        let (mut own, spare) = (start().await, start().await);
        let d = dir(&format!("reserve-unused-{}", models.len()));
        let reserve = WorkerSpec::new("spare", spare.url(), EndpointKind::Chat).reserve();
        let workers = vec![worker("own", &own, 1), HttpWorker::new(reserve).unwrap()];
        own.kill().await;
        let store = JsonlStore::new(d.join("out.jsonl"));
        let cfg = RunConfig {
            ready_grace: Duration::from_millis(200),
            ..cfg()
        };
        let run = BatchRun::new(queue_of(&d, &[item(0)]).await, workers, store).with_config(cfg);
        let ended = tokio::time::timeout(Duration::from_secs(5), run.run()).await;
        let e = ended.expect("waits for ever").unwrap_err();
        assert!(e.to_string().contains("reserve"), "{e}");
        assert_eq!(spare.served(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }
}

/// What a reserve worker could take, and finds nothing of, is still there for the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reserve_with_nothing_to_do_leaves_the_work_to_another() {
    let own = Engine::serving(&["a", "c"], 1500).await;
    let mut gone = Engine::serving(&["b"], 1).await;
    let (for_a, for_b) = (
        Engine::serving(&["a"], 1).await,
        Engine::serving(&["b"], 1).await,
    );
    let d = dir("reserve-two");
    let reserve = |id: &str, e: &Engine| {
        let spec = WorkerSpec::new(id, e.url(), EndpointKind::Chat).concurrency(8);
        HttpWorker::new(spec.reserve()).unwrap()
    };
    let workers = vec![
        worker("own", &own, 1),
        worker("gone", &gone, 1),
        reserve("for-a", &for_a),
        reserve("for-b", &for_b),
    ];
    gone.kill().await;
    let items = ["c", "a", "b"].iter().enumerate().map(|(i, model)| {
        let mut item = item(i);
        item.body["model"] = (*model).into();
        item
    });
    let items: Vec<Item> = items.collect();
    let store = JsonlStore::new(d.join("out.jsonl"));
    let run = BatchRun::new(queue_of(&d, &items).await, workers, store).with_config(cfg());
    // Late already, so the reserve may have whatever is left.
    let run = run.with_deadline(forge_core::now_ms() - 1);
    let began = Instant::now();
    let work = async {
        run.run().await.unwrap();
    };
    let served = async {
        until("the reserve to do `b`", || for_b.served() == 1).await;
        began.elapsed()
    };
    let (_, took) = tokio::join!(work, served);
    assert!(
        took < Duration::from_millis(1000),
        "waited for `c`: {took:?}"
    );
    let _ = std::fs::remove_dir_all(&d);
}

/// Two runs share an engine that does one request at a time, and one of them has nearly all
/// of it. An item of the other waits for its turn for longer than its lease lasts. It is
/// still that run's: given out again, it would be answered twice, and paid for twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_that_waits_for_its_turn_keeps_its_lease() {
    let e = Engine::start(50).await;
    let (d1, d2) = (dir("turn-1"), dir("turn-2"));
    let items: Vec<Item> = (0..40).map(item).collect();
    let endpoint = worker("w0", &e, 1);
    let run = |d: std::path::PathBuf, n: usize, weight: u32| {
        let (endpoint, items) = (endpoint.sibling_with(weight).unwrap(), &items[..n]);
        async move {
            let store = JsonlStore::new(d.join("out.jsonl"));
            let run = BatchRun::new(queue_of(&d, items).await, vec![endpoint], store);
            let short = Duration::from_millis(300);
            let cfg = RunConfig {
                lease_for: short,
                lease_max: short,
                ..cfg()
            };
            let totals = run.with_config(cfg).run().await.unwrap();
            assert_clean(&d, &totals, n);
            let _ = std::fs::remove_dir_all(&d);
        }
    };
    tokio::join!(run(d1, 40, 100), run(d2, 5, 1));
    assert_eq!(e.state.requests.load(Ordering::SeqCst), 45);
}
