//! `forge serve-batch --on-complete`, against the real binary: somebody other than the
//! client that polls hears that a batch ended.

#[path = "support/engine.rs"]
mod engine;

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use engine::Engine;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

fn tmp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("forge-bhook-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn serve_batch(data_dir: &std::path::Path, workers: &str) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_forge"));
    c.env_remove("FORGE_API_KEY")
        .env_remove("FORGE_ON_COMPLETE")
        .args(["serve-batch", "--listen", "127.0.0.1:0", "--data-dir"])
        .arg(data_dir)
        .args(["--workers", workers])
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    c
}

/// The server and its base URL, which it prints once it is listening.
async fn start(mut command: Command) -> (Child, String) {
    let mut child = command.spawn().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let first = lines.next_line().await.unwrap().unwrap();
    let base = first.split_whitespace().find(|w| w.starts_with("http://"));
    let base = base.expect(&first).to_string();
    // Its other lines still need somewhere to go.
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    (child, base)
}

async fn post(url: String, body: impl Into<reqwest::Body>) -> Value {
    let sent = reqwest::Client::new().post(url).body(body).send().await;
    sent.unwrap().json().await.unwrap()
}

async fn submit(base: &str, n: usize) -> String {
    let lines: Vec<String> = (0..n)
        .map(|i| {
            json!({
                "custom_id": format!("r{i}"), "method": "POST",
                "url": "/v1/chat/completions", "body": {"model": "m", "messages": []}
            })
            .to_string()
        })
        .collect();
    let file = post(format!("{base}/v1/files"), lines.join("\n")).await;
    let batch = json!({"input_file_id": file["id"], "endpoint": "/v1/chat/completions"});
    let batch = post(format!("{base}/v1/batches"), batch.to_string()).await;
    batch["id"].as_str().unwrap().to_string()
}

async fn get(base: &str, id: &str) -> Value {
    let url = format!("{base}/v1/batches/{id}");
    reqwest::get(url).await.unwrap().json().await.unwrap()
}

async fn until<T, F>(what: &str, ready: impl Fn() -> F) -> T
where
    F: std::future::Future<Output = Option<T>>,
{
    for _ in 0..400 {
        if let Some(t) = ready().await {
            return t;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never happened: {what}");
}

#[tokio::test]
async fn each_batch_that_ends_is_posted_as_the_api_shows_it() {
    let (dir, engine) = (tmp("post"), Engine::start(5).await);
    let hook = MockServer::start().await;
    // The endpoint is failing, which is not the batches' business.
    let failing = ResponseTemplate::new(500);
    Mock::given(method("POST"))
        .respond_with(failing)
        .mount(&hook)
        .await;
    // A chat webhook's URL is a secret, and the arguments of a process are not.
    let mut command = serve_batch(&dir, &engine.url());
    command.env("FORGE_ON_COMPLETE", hook.uri());
    let (_server, base) = start(command).await;

    let ids = [submit(&base, 20).await, submit(&base, 30).await];
    let posted = until("both are posted", || async {
        let posted = hook.received_requests().await.unwrap();
        (posted.len() == 2).then_some(posted)
    })
    .await;
    let posted: Vec<Value> = posted.iter().map(|r| r.body_json().unwrap()).collect();
    for (id, n) in ids.iter().zip([20, 30]) {
        let batch = posted.iter().find(|b| b["id"] == **id).unwrap();
        assert_eq!(batch["status"], "completed", "{batch}");
        assert_eq!(batch["request_counts"]["completed"], n, "{batch}");
        assert_eq!(*batch, get(&base, id).await);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A batch that ended just before the server was told to stop is not lost on the way out.
#[cfg(unix)]
#[tokio::test]
async fn a_server_told_to_stop_first_delivers_what_it_still_has_to_tell() {
    let (dir, engine) = (tmp("stop"), Engine::start(5).await);
    let told = dir.join("told.json");
    let program = dir.join("slow-hook");
    let script = format!("#!/bin/sh\nsleep 1\nexec cat > '{}'\n", told.display());
    std::fs::write(&program, script).unwrap();
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    std::fs::set_permissions(&program, mode).unwrap();
    let hook = program.display().to_string();
    let mut command = serve_batch(&dir.join("data"), &engine.url());
    command.args(["--on-complete", &hook]);
    let (mut server, base) = start(command).await;

    let id = submit(&base, 5).await;
    until("the batch completes", || async {
        (get(&base, &id).await["status"] == "completed").then_some(())
    })
    .await;
    assert!(!told.exists(), "the program is still at it");
    let pid = server.id().unwrap().to_string();
    let term = Command::new("kill").args(["-TERM", &pid]).status().await;
    assert!(term.unwrap().success());
    let exit = tokio::time::timeout(Duration::from_secs(20), server.wait()).await;
    assert!(exit.expect("it stops").unwrap().success());
    let told: Value = serde_json::from_slice(&std::fs::read(&told).unwrap()).unwrap();
    assert_eq!(
        (&told["id"], &told["status"]),
        (&json!(id), &json!("completed"))
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_target_that_is_none_is_refused_before_the_server_starts() {
    let dir = tmp("blank");
    let mut command = serve_batch(&dir, "http://127.0.0.1:1");
    let refused = command.args(["--on-complete", "  "]).output().await;
    assert_eq!(refused.unwrap().status.code(), Some(3));
    let _ = std::fs::remove_dir_all(&dir);
}
