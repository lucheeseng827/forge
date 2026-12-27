//! `forge fleet` against the real binary: what it reports, what it exits with, and that
//! it never sends an endpoint any work.

use std::process::{Command, Output};

use serde_json::{json, Value};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn get(server: &MockServer, route: &str, reply: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(route))
        .respond_with(reply)
        .mount(server)
        .await;
}

fn models(owned_by: &str, ids: &[&str]) -> ResponseTemplate {
    let data: Vec<Value> = ids
        .iter()
        .map(|id| json!({"id": id, "object": "model", "owned_by": owned_by}))
        .collect();
    ResponseTemplate::new(200).set_body_json(json!({"object": "list", "data": data}))
}

/// A healthy engine that says it is `owned_by`, with vLLM's metric if it is vLLM.
async fn engine(owned_by: &str, ids: &[&str]) -> MockServer {
    let s = MockServer::start().await;
    get(&s, "/health", ResponseTemplate::new(200)).await;
    get(&s, "/v1/models", models(owned_by, ids)).await;
    if owned_by == "vllm" {
        let metrics = "vllm:num_requests_running 9\nvllm:num_requests_waiting 3\n";
        get(
            &s,
            "/metrics",
            ResponseTemplate::new(200).set_body_string(metrics),
        )
        .await;
    }
    s
}

async fn forge(args: Vec<String>, env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge"));
    cmd.args(args);
    // The keys of whoever runs these tests are not part of them.
    for (var, _) in std::env::vars_os() {
        if var.to_string_lossy().starts_with("FORGE_WORKER_API_KEY") {
            cmd.env_remove(var);
        }
    }
    cmd.envs(env.iter().copied());
    tokio::task::spawn_blocking(move || cmd.output().unwrap())
        .await
        .unwrap()
}

async fn fleet(workers: &str, env: &[(&str, &str)]) -> (i32, Value) {
    let args = [
        "fleet",
        "--json",
        "--concurrency",
        "32",
        "--workers",
        workers,
    ];
    let out = forge(args.map(str::to_string).to_vec(), env).await;
    let report = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&out.stderr)));
    (out.status.code().unwrap(), report)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_healthy_fleet_is_described_without_being_given_any_work() {
    let (a, b) = (
        engine("vllm", &["m"]).await,
        engine("sglang", &["m", "m-lora"]).await,
    );
    get(
        &b,
        "/v1/loads",
        ResponseTemplate::new(200)
            .set_body_json(json!({"loads": [{"num_running_reqs": 8, "num_waiting_reqs": 5}]})),
    )
    .await;
    let (code, r) = fleet(&format!("{},fast=sglang:{}", a.uri(), b.uri()), &[]).await;
    assert_eq!(code, 0);
    assert_eq!((&r["usable"], &r["total"]), (&json!(2), &json!(2)));
    assert_eq!(r["window"], 64, "32 on each");
    assert_eq!(r["warnings"], json!([]), "`m` is served by both");
    let (a_says, b_says) = (&r["workers"][0], &r["workers"][1]);
    assert_eq!(a_says["worker_id"], "w0");
    assert_eq!(a_says["engine"], "vllm");
    assert_eq!(a_says["queue_depth"], 3);
    assert_eq!(b_says["worker_id"], "fast");
    assert_eq!(b_says["engine"], "sglang");
    assert_eq!(b_says["models"], json!(["m", "m-lora"]));
    assert_eq!(b_says["queue_depth"], 5);
    for w in [a_says, b_says] {
        assert_eq!(w["warnings"], json!([]));
    }
    for server in [&a, &b] {
        for request in server.received_requests().await.unwrap() {
            assert_eq!(request.method.as_str(), "GET", "no inference: {request:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_unusable_endpoint_says_why_and_fails_the_check() {
    let loading = MockServer::start().await;
    get(&loading, "/health", ResponseTemplate::new(503)).await;
    // `--api-key` guards an engine's `/v1` routes and leaves `/health` open, so a run
    // calls it ready and then has every item refused.
    let locked = MockServer::start().await;
    get(&locked, "/health", ResponseTemplate::new(200)).await;
    get(&locked, "/v1/models", ResponseTemplate::new(401)).await;
    // Bound and not listening: refused, and nobody else can be given the port.
    let gone = tokio::net::TcpSocket::new_v4().unwrap();
    gone.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let gone_url = format!("http://{}", gone.local_addr().unwrap());

    let forbids = MockServer::start().await;
    get(&forbids, "/health", ResponseTemplate::new(200)).await;
    get(&forbids, "/v1/models", ResponseTemplate::new(403)).await;
    // Answers 404 to everything.
    let no_health_route = MockServer::start().await;

    let good = engine("vllm", &["m"]).await;
    let workers = [
        loading.uri(),
        locked.uri(),
        gone_url,
        forbids.uri(),
        no_health_route.uri(),
        good.uri(),
    ];
    let (code, r) = fleet(&workers.join(","), &[]).await;
    assert_eq!(code, 1, "one endpoint that cannot be used fails the check");
    assert_eq!((&r["usable"], &r["window"]), (&json!(1), &json!(32)));
    for (i, why) in [
        (0, "503"),
        (1, "wants an API key (401)"),
        (2, "refused"),
        (3, "wants an API key (403)"),
        (4, "declare it `openai-api:"),
    ] {
        let w = &r["workers"][i];
        assert_eq!(w["usable"], false);
        let problem = w["problem"].as_str().unwrap();
        assert!(problem.contains(why), "{i}: {problem}");
    }
    assert_eq!(r["workers"][5]["usable"], true);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_hint_a_repeated_endpoint_and_mixed_models_are_warned_about() {
    let (sglang, other) = (engine("sglang", &["a"]).await, engine("vllm", &["b"]).await);
    // The same endpoint, in both of the ways a base URL is written.
    let (code, r) = fleet(
        &format!("{},{},{}/v1", sglang.uri(), other.uri(), other.uri()),
        &[],
    )
    .await;
    assert_eq!(code, 0, "a run can use all of them, so it is not a failure");
    let hint = r["workers"][0]["warnings"][0].as_str().unwrap();
    assert!(
        hint.contains(&format!("write `sglang:{}`", sglang.uri())),
        "{hint}"
    );
    let warnings: Vec<&str> = (r["warnings"].as_array().unwrap().iter())
        .map(|w| w.as_str().unwrap())
        .collect();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    assert!(warnings[0].contains("w1 and w2 are the same endpoint"));
    assert!(warnings[1].contains("no model is served by all of w0, w1, w2"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hosted_api_is_asked_with_its_key() {
    let api = MockServer::start().await;
    Mock::given(path("/v1/models"))
        .and(header("authorization", "Bearer right"))
        .respond_with(models("someone", &["big"]))
        .with_priority(1)
        .mount(&api)
        .await;
    get(&api, "/v1/models", ResponseTemplate::new(401)).await;
    let workers = format!("spill=openai-api:{}/v1", api.uri());
    let problem = |r: &Value| r["workers"][0]["problem"].as_str().unwrap().to_string();

    let (code, r) = fleet(&workers, &[]).await;
    assert_eq!(code, 1);
    assert!(
        problem(&r).contains("set FORGE_WORKER_API_KEY_SPILL"),
        "{r}"
    );

    let (code, r) = fleet(&workers, &[("FORGE_WORKER_API_KEY_SPILL", "wrong")]).await;
    assert_eq!(code, 1);
    assert!(problem(&r).contains("refused the API key"), "{r}");
    assert!(!r.to_string().contains("wrong"), "never prints a key: {r}");

    let (code, r) = fleet(&workers, &[("FORGE_WORKER_API_KEY_SPILL", "right")]).await;
    assert_eq!(code, 0, "{r}");
    assert_eq!(r["workers"][0]["models"], json!(["big"]));
    assert_eq!(r["workers"][0]["warnings"], json!([]));
}

/// A hosted API is not asked for its health, so this is all there is to go on.
#[tokio::test(flavor = "multi_thread")]
async fn a_hosted_api_that_is_down_is_unusable_and_one_that_lists_no_models_is_not() {
    for (status, exit) in [(503, 1), (500, 1), (404, 0), (501, 0), (403, 0)] {
        let api = MockServer::start().await;
        get(&api, "/v1/models", ResponseTemplate::new(status)).await;
        let (code, r) = fleet(&format!("openai-api:{}", api.uri()), &[]).await;
        assert_eq!(code, exit, "{status}: {r}");
        let w = &r["workers"][0];
        let said = if exit == 1 {
            &w["problem"]
        } else {
            &w["warnings"][0]
        };
        assert!(said.as_str().unwrap().contains(&status.to_string()), "{r}");
    }
}

/// An endpoint picks its model names, so they must not be able to write to the terminal.
#[tokio::test(flavor = "multi_thread")]
async fn a_model_name_cannot_forge_a_line_of_the_report() {
    let name = "m\nw1  ok\u{1b}[2K\u{202e}";
    let s = engine("vllm", &[name]).await;
    let args = ["fleet", "--workers", &s.uri()].map(str::to_string);
    let text = String::from_utf8(forge(args.to_vec(), &[]).await.stdout).unwrap();
    assert!(text.contains(r"m\nw1  ok\u{1b}[2K\u{202e}"), "{text}");
    let (_, r) = fleet(&s.uri(), &[]).await;
    assert_eq!(r["workers"][0]["models"], json!([name]), "exact in JSON");
}

/// The base URL as every OpenAI client writes it, and as our own example does.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_works_with_a_base_url_that_ends_in_v1() {
    let s = engine("vllm", &["m"]).await;
    let reply = json!({"choices": [{"message": {"content": "ok"}}],
                       "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}});
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(reply))
        .expect(3)
        .mount(&s)
        .await;
    let dir = std::env::temp_dir().join(format!("forge-preflight-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let at = |name: &str| dir.join(name).display().to_string();
    let lines: String = (0..3)
        .map(|i| {
            format!(
                "{}\n",
                json!({"custom_id": format!("c{i}"), "method": "POST",
                       "url": "/v1/chat/completions", "body": {"model": "m", "messages": []}})
            )
        })
        .collect();
    std::fs::write(dir.join("in.jsonl"), lines).unwrap();
    let args = [
        "run",
        "--input",
        &at("in.jsonl"),
        "--out",
        &at("out.jsonl"),
        "--checkpoint",
        &at("ck.db"),
        "--workers",
        &format!("{}/v1", s.uri()),
    ]
    .map(str::to_string);
    let out = forge(args.to_vec(), &[]).await;
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
