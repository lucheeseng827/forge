//! A fleet whose engines serve different models, against the real binary: each item goes to
//! an engine that serves the model it names, or waits for it.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde_json::{json, Value};
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

/// vLLM as far as models go: it lists `model`, and answers 404 to any other.
async fn vllm(model: &str) -> MockServer {
    let s = MockServer::start().await;
    let list = json!({"data": [{"id": model, "owned_by": "vllm"}]});
    let answer = json!({"model": model, "choices": [{"message": {"content": "ok"}}],
                        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}});
    for (verb, route, reply) in [
        ("GET", "/health", ResponseTemplate::new(200)),
        (
            "GET",
            "/v1/models",
            ResponseTemplate::new(200).set_body_json(list),
        ),
        (
            "POST",
            "/v1/chat/completions",
            ResponseTemplate::new(404).set_body_string("no such model"),
        ),
    ] {
        let mock = Mock::given(method(verb)).and(path(route));
        mock.respond_with(reply).mount(&s).await;
    }
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"model": model})))
        .respond_with(ResponseTemplate::new(200).set_body_json(answer))
        .with_priority(1)
        .mount(&s)
        .await;
    s
}

/// The `model` of every request the engine was sent.
async fn asked_for(s: &MockServer) -> Vec<String> {
    let requests = s.received_requests().await.unwrap();
    requests
        .iter()
        .filter(|r| r.method.as_str() == "POST")
        .map(|r| {
            let body: Value = r.body_json().unwrap();
            body["model"].as_str().unwrap().to_string()
        })
        .collect()
}

/// A directory with 20 items for each of `models`, one after the other.
fn job(name: &str, models: &[&str]) -> PathBuf {
    let d = std::env::temp_dir().join(format!("forge-models-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let lines: String = (0..20 * models.len())
        .map(|i| {
            let body = json!({"model": models[i % models.len()], "messages": []});
            let item = json!({"custom_id": format!("c{i}"), "method": "POST",
                              "url": "/v1/chat/completions", "body": body});
            format!("{item}\n")
        })
        .collect();
    std::fs::write(d.join("in.jsonl"), lines).unwrap();
    d
}

/// Run `forge <args>` in `dir`: its exit code, stdout and stderr.
async fn forge(dir: &Path, args: &str) -> (i32, String, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge"));
    cmd.current_dir(dir).args(args.split(' '));
    let out = tokio::task::spawn_blocking(move || cmd.output().unwrap())
        .await
        .unwrap();
    let text = |b: Vec<u8>| String::from_utf8(b).unwrap();
    (
        out.status.code().unwrap(),
        text(out.stdout),
        text(out.stderr),
    )
}

async fn status(dir: &Path) -> Value {
    let (_, report, _) = forge(dir, "status --checkpoint c.db --json").await;
    serde_json::from_str(&report).unwrap()
}

fn run(engines: &[&MockServer], more: &str) -> String {
    let urls: Vec<String> = engines.iter().map(|e| e.uri()).collect();
    format!(
        "run --input in.jsonl --out out.jsonl --checkpoint c.db --concurrency 4 --workers {}{more}",
        urls.join(",")
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn each_item_goes_to_an_engine_that_serves_its_model() {
    let (a, b) = (vllm("a").await, vllm("b").await);
    let d = job("mixed", &["a", "b"]);
    let (code, _, err) = forge(&d, &run(&[&a, &b], "")).await;
    assert_eq!(code, 0, "{err}");
    assert_eq!(asked_for(&a).await, ["a"; 20]);
    assert_eq!(asked_for(&b).await, ["b"; 20]);
    let _ = std::fs::remove_dir_all(d);
}

/// The one engine that serves them is down. They are good items, so they are kept for it.
#[tokio::test(flavor = "multi_thread")]
async fn items_wait_for_the_engine_that_serves_their_model() {
    let (a, b) = (vllm("a").await, vllm("b").await);
    let up = Arc::new(AtomicBool::new(false));
    let is_up = Arc::clone(&up);
    Mock::given(path("/health"))
        .respond_with(move |_: &Request| {
            let up = is_up.load(Ordering::SeqCst);
            ResponseTemplate::new(if up { 200 } else { 503 })
        })
        .with_priority(1)
        .mount(&b)
        .await;
    let d = job("waits", &["a", "b"]);
    let args = run(&[&a, &b], " --ready-grace-secs 1 --probe-secs 1");
    let (code, _, err) = forge(&d, &args).await;
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("20 item(s) name a model"), "{err}");
    assert_eq!(asked_for(&a).await, ["a"; 20], "nothing it does not serve");

    let s = status(&d).await;
    assert_eq!((&s["done"], &s["dead"]), (&json!(20), &json!(0)));
    assert_eq!(s["pending"], 20);
    assert_eq!(s["waiting_models"], json!(["b"]));
    let (_, text, _) = forge(&d, "status --checkpoint c.db").await;
    assert!(text.contains(" waiting_for_a_worker[b]"), "{text}");

    up.store(true, Ordering::SeqCst);
    let resume = format!("resume --checkpoint c.db --workers {},{}", a.uri(), b.uri());
    let (code, _, err) = forge(&d, &resume).await;
    assert_eq!(code, 0, "{err}");
    assert_eq!(asked_for(&b).await, ["b"; 20]);
    let s = status(&d).await;
    assert_eq!((&s["done"], &s["dead"]), (&json!(40), &json!(0)));
    assert_eq!(s["waiting_models"], json!([]));
    let _ = std::fs::remove_dir_all(d);
}

/// Exit code 2 says that a resume will finish the job, and no resume can finish these.
#[tokio::test(flavor = "multi_thread")]
async fn a_model_that_nobody_serves_fails_with_the_engines_own_answer() {
    let (a, b) = (vllm("a").await, vllm("b").await);
    let d = job("typo", &["a", "b", "tpyo"]);
    let (code, _, err) = forge(&d, &run(&[&a, &b], "")).await;
    assert_eq!(code, 4, "{err}");
    let s = status(&d).await;
    assert_eq!((&s["done"], &s["dead"]), (&json!(40), &json!(20)));
    assert_eq!(s["failure_reasons"], json!({"client_error": 20}));
    let _ = std::fs::remove_dir_all(d);
}
