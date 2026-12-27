//! `forge cost --by model|worker`: the lines, and that they add up to the report.

use std::process::Command;

use serde_json::{json, Value};

fn cost(results: &str, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_forge"))
        .args(["cost", "--results", results])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn cost_by_model_and_by_worker_add_up_to_the_report() {
    let dir = std::env::temp_dir().join(format!("forge-cost-by-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let results = dir.join("results.jsonl");
    // (model, worker, prompt, completion), the last from an engine that names no model.
    let rows = [
        (json!({"model": "small"}), "w0", 100_000, 50_000),
        (json!({"model": "big"}), "w0", 1_000_000, 500_000),
        (json!({"model": "big"}), "w1", 1_000_000, 500_000),
        (json!({}), "w1", 10_000, 0),
    ];
    let lines: String = rows
        .iter()
        .enumerate()
        .map(|(i, (body, worker, p, c))| {
            let line = json!({
                "custom_id": format!("c{i}"),
                "response": {"status_code": 200, "body": body},
                "usage": {"prompt_tokens": p, "completion_tokens": c, "total_tokens": p + c},
                "worker_id": worker, "latency_ms": 1, "attempt": 1, "completed_at": 0,
            });
            format!("{line}\n")
        })
        .collect();
    std::fs::write(&results, lines).unwrap();
    let results = results.display().to_string();
    let prices = [
        "--gpu-cost",
        "1",
        "--online-per-mtok-input",
        "1",
        "--online-per-mtok-output",
        "2",
    ];

    let plain = cost(&results, &[&prices[..], &["--json"]].concat());
    let whole: Value = serde_json::from_str(&plain).unwrap();
    assert!(whole.get("lines").is_none() && whole.get("by").is_none());

    let names = |by: &str| -> Vec<Value> {
        let out = cost(&results, &[&prices[..], &["--json", "--by", by]].concat());
        let r: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(r["by"], by);
        let lines = r["lines"].as_array().unwrap();
        for sum_of in [
            "items",
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
        ] {
            let sum: u64 = lines.iter().map(|l| l[sum_of].as_u64().unwrap()).sum();
            assert_eq!(sum, whole[sum_of].as_u64().unwrap(), "{sum_of} by {by}");
            assert_eq!(r[sum_of], whole[sum_of], "the report itself is unchanged");
        }
        let online: f64 = lines
            .iter()
            .map(|l| l["online_cost_usd"].as_f64().unwrap())
            .sum();
        assert!((online - whole["online_cost_usd"].as_f64().unwrap()).abs() < 1e-9);
        // One figure for the whole run: a share of it per line would be a guess.
        assert!(lines.iter().all(|l| l.get("forge_cost_usd").is_none()));
        lines.iter().map(|l| l["name"].clone()).collect()
    };
    assert_eq!(names("model"), [json!("big"), json!("small"), Value::Null]);
    assert_eq!(names("worker"), [json!("w0"), json!("w1")]);

    let text = cost(&results, &["--by", "model"]);
    assert!(
        text.contains("(not stated)") && !text.contains("ONLINE"),
        "{text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
