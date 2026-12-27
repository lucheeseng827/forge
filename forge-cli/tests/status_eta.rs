//! `forge status` on a checkpoint a run is working on: how fast, and how much longer.

use std::process::Command;
use std::time::Duration;

use forge_core::{Item, Queue};
use forge_queue::SqliteQueue;
use serde_json::{json, Value};

fn status(checkpoint: &str, format: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_forge"))
        .args(["status", "--checkpoint", checkpoint])
        .args(format)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn status_gives_a_speed_and_a_finish_time_while_a_run_is_working() {
    let dir = std::env::temp_dir().join(format!("forge-status-eta-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ck = dir.join("ck.db").display().to_string();
    let items: Vec<Item> = (0..1000)
        .map(|i| serde_json::from_value(json!({"custom_id": format!("c{i}"), "body": {}})).unwrap())
        .collect();
    let q = SqliteQueue::open(&ck).unwrap();
    q.enqueue(&items).await.unwrap();

    // Nothing is running it: no speed, and no promise.
    let r: Value = serde_json::from_str(&status(&ck, &["--json"])).unwrap();
    assert_eq!(
        (&r["items_per_sec"], &r["eta_secs"]),
        (&Value::Null, &Value::Null)
    );
    assert!(!status(&ck, &[]).contains("eta="));
    assert!(!status(&ck, &["--prometheus"]).contains("forge_eta_seconds"));

    // What a run records, at 10 items in at least half a second.
    q.start_progress().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    q.record_progress(10).await.unwrap();

    let r: Value = serde_json::from_str(&status(&ck, &["--json"])).unwrap();
    let speed = r["items_per_sec"].as_f64().unwrap();
    assert!(speed > 0.0 && speed <= 20.0, "{speed}");
    assert_eq!(
        r["eta_secs"].as_u64().unwrap(),
        (1000.0 / speed).ceil() as u64
    );
    let text = status(&ck, &[]);
    assert!(
        text.contains(" items_per_sec=") && text.contains(" eta="),
        "{text}"
    );
    let prom = status(&ck, &["--prometheus"]);
    assert!(
        prom.contains("\nforge_items_per_second ") && prom.contains("\nforge_eta_seconds "),
        "{prom}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
