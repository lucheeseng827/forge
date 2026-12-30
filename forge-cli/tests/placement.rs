//! Where the real binary sends work: the options of `--workers` entries, `--zone` and
//! `--finish-within`, and what a bare `resume` remembers of them.

#[path = "support/engine.rs"]
mod engine;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::Ordering;

use engine::Engine;
use serde_json::{json, Value};

struct Job {
    dir: PathBuf,
}

impl Job {
    fn new(name: &str, items: usize) -> Self {
        let dir = std::env::temp_dir().join(format!("forge-place-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let line = |i| {
            let body = json!({"model": "m", "messages": []});
            json!({"custom_id": format!("r{i}"), "url": "/v1/chat/completions", "body": body})
        };
        let lines: Vec<String> = (0..items).map(|i| line(i).to_string()).collect();
        std::fs::write(dir.join("in.jsonl"), lines.join("\n")).unwrap();
        Self { dir }
    }

    fn path(&self, name: &str) -> String {
        self.dir.join(name).to_str().unwrap().to_string()
    }

    /// `run` or `resume` over `workers`, with one request at a time to each.
    async fn forge(&self, command: &str, workers: &str, more: &[&str]) -> (i32, String) {
        let mut args = vec![command.to_string()];
        if command == "run" {
            args.extend(["--input".into(), self.path("in.jsonl")]);
        }
        for (flag, file) in [("--out", "out.jsonl"), ("--checkpoint", "ckpt.db")] {
            args.extend([flag.into(), self.path(file)]);
        }
        let fixed = [
            "--concurrency",
            "1",
            "--ready-grace-secs",
            "1",
            "--workers",
            workers,
        ];
        args.extend(fixed.iter().chain(more).map(|s| s.to_string()));
        let out = forge(args).await;
        let said = String::from_utf8_lossy(&out.stderr).to_string();
        (out.status.code().expect("not a signal"), said)
    }

    /// The zones that the results came from.
    fn zones(&self) -> Vec<Value> {
        let lines = std::fs::read_to_string(self.dir.join("out.jsonl")).unwrap();
        let zone = |l| serde_json::from_str::<Value>(l).unwrap()["zone"].clone();
        lines.lines().map(zone).collect()
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn forge(args: Vec<String>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge"));
    cmd.args(args);
    let run = tokio::task::spawn_blocking(move || cmd.output().unwrap());
    run.await.unwrap()
}

fn requests(e: &Engine) -> usize {
    e.state.requests.load(Ordering::SeqCst)
}

/// The dangerous case is the second command: it does not say where the job may go, because
/// whoever types it at night does not know that it matters.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_keeps_to_the_zone_of_its_run() {
    let (mut eu, us) = (Engine::start(0).await, Engine::start(0).await);
    let workers = format!("us={};zone=us,eu={};zone=eu", us.url(), eu.url());
    let job = Job::new("zone", 5);
    eu.kill().await;
    let (code, said) = job.forge("run", &workers, &["--zone", "eu"]).await;
    // Its fleet is gone, as far as it is concerned. The items are still there.
    assert_eq!(code, 1, "{said}");
    eu.revive().await;
    let (code, said) = job.forge("resume", &workers, &[]).await;
    assert_eq!((code, requests(&us)), (0, 0), "{said}");
    assert_eq!(job.zones(), vec![json!("eu"); 5]);
}

/// A checkpoint that is built again knows nothing of the run, unless it is told.
#[tokio::test(flavor = "multi_thread")]
async fn a_rebuilt_checkpoint_keeps_to_the_zone_it_is_given() {
    let (eu, us) = (Engine::start(0).await, Engine::start(0).await);
    let workers = format!("us={};zone=us,eu={};zone=eu", us.url(), eu.url());
    let job = Job::new("zone-rebuilt", 5);
    let (code, _) = job.forge("run", &workers, &["--zone", "eu"]).await;
    assert_eq!(code, 0);
    let out = std::fs::read_to_string(job.dir.join("out.jsonl")).unwrap();
    let first: Vec<&str> = out.lines().take(2).collect();
    std::fs::write(job.dir.join("out.jsonl"), first.join("\n") + "\n").unwrap();
    let args = ["rebuild", "--zone", "eu", "--input"].map(String::from);
    let mut args = args.to_vec();
    args.extend([job.path("in.jsonl"), "--out".into(), job.path("out.jsonl")]);
    args.extend(["--checkpoint".into(), job.path("again.db")]);
    let built = forge(args).await;
    let said = String::from_utf8_lossy(&built.stderr);
    assert_eq!(built.status.code(), Some(2), "3 of 5 are missing: {said}");
    std::fs::rename(job.dir.join("again.db"), job.dir.join("ckpt.db")).unwrap();
    for left in ["ckpt.db-wal", "ckpt.db-shm"] {
        let _ = std::fs::remove_file(job.dir.join(left));
    }
    let (code, said) = job.forge("resume", &workers, &[]).await;
    assert_eq!((code, requests(&us)), (0, 0), "{said}");
}

/// What the budget does not cover is not failed: it is left for the next day, or for the
/// other workers. A restart does not begin the day again.
#[tokio::test(flavor = "multi_thread")]
async fn a_daily_budget_is_kept_over_a_restart_and_left_items_are_not_lost() {
    let cloud = Engine::start(0).await;
    let workers = format!("cloud={};daily-requests=3", cloud.url());
    let job = Job::new("budget", 5);
    for command in ["run", "resume"] {
        let (code, said) = job.forge(command, &workers, &[]).await;
        assert_eq!((code, requests(&cloud)), (1, 3), "{command}: {said}");
        assert!(said.contains("daily budget of 3 requests"), "{said}");
    }
    let own = Engine::start(0).await;
    let both = format!("{workers},own={}", own.url());
    let (code, said) = job.forge("resume", &both, &[]).await;
    assert_eq!(
        (code, requests(&cloud), requests(&own)),
        (0, 3, 2),
        "{said}"
    );
}

/// On its own the first engine would need three seconds.
#[tokio::test(flavor = "multi_thread")]
async fn the_reserve_is_used_to_finish_within_the_time() {
    let (own, spare) = (Engine::start(150).await, Engine::start(0).await);
    let workers = format!("own={},spare={};reserve", own.url(), spare.url());
    let job = Job::new("reserve", 20);
    // A minute is the least there is to say, and enough: nothing is spent.
    let (code, said) = job.forge("run", &workers, &["--finish-within", "1m"]).await;
    assert_eq!((code, requests(&spare)), (0, 0), "{said}");
    // The deadline is remembered, or this would be refused.
    let (code, said) = job.forge("resume", &workers, &[]).await;
    assert_eq!(code, 0, "{said}");
}

/// As a Kubernetes Job starts the same command again after an eviction.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_is_started_again_is_still_due_when_it_was() {
    let e = Engine::start(0).await;
    // Leaves an item for later.
    let workers = format!("a={};daily-requests=1", e.url());
    let job = Job::new("due", 2);
    let due = || {
        let queue = forge_queue::SqliteQueue::open(Path::new(&job.path("ckpt.db"))).unwrap();
        queue.job_due().unwrap().unwrap()
    };
    let (code, said) = job.forge("run", &workers, &["--finish-within", "8h"]).await;
    assert_eq!(code, 1, "{said}");
    let first = due();
    job.forge("run", &workers, &["--finish-within", "8h"]).await;
    assert_eq!(due(), first);
    job.forge("resume", &workers, &["--finish-within", "9h"])
        .await;
    assert!(due() >= first + 3_600_000, "it was asked for");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fleet_that_cannot_do_what_it_is_told_is_a_usage_error() {
    let job = Job::new("usage", 1);
    let url = "http://127.0.0.1:9";
    for (entry, flags, names) in [
        (";zones=eu", &[][..], "zone=NAME"),
        (";zone=eu", &["--zone", "uk"], "\"uk\""),
        ("", &["--zone", "eu"], "none of them says"),
        (";zone=eu", &["--zone", "eu,"], "--zone"),
        (",http://127.0.0.1:10;reserve", &[], "--finish-within"),
        (
            ",http://127.0.0.1:10;reserve",
            &["--finish-within", "8h", "--probe-secs", "0"],
            "--probe-secs 0",
        ),
    ] {
        let (code, said) = job.forge("run", &format!("{url}{entry}"), flags).await;
        assert_eq!(code, 3, "{entry} {flags:?}: {said}");
        assert!(said.contains(names), "{entry} {flags:?}: {said}");
    }
    // Refused, so there is no job: a run that is spelled right starts afresh.
    let left = |name: &str| Path::new(&job.path(name)).exists();
    assert!(!left("out.jsonl"));
}

#[tokio::test(flavor = "multi_thread")]
async fn forge_fleet_shows_what_the_entries_say() {
    let e = Engine::serving(&["m"], 0).await;
    let entry = format!("a={};zone=eu;reserve;daily-tokens=5M", e.url());
    let args = |more: &[&str]| {
        let args = ["fleet", "--workers", &entry];
        args.iter().chain(more).map(|s| s.to_string()).collect()
    };
    let json: Value = serde_json::from_slice(&forge(args(&["--json"])).await.stdout).unwrap();
    let w = &json["workers"][0];
    assert_eq!((&w["zone"], &w["reserve"]), (&json!("eu"), &json!(true)));
    assert_eq!(w["daily_tokens"], 5_000_000);
    assert_eq!(w["daily_requests"], Value::Null);
    let text = String::from_utf8(forge(args(&[])).await.stdout).unwrap();
    assert!(
        text.contains("(zone eu, reserve, 5000000 tokens a day)"),
        "{text}"
    );
}
