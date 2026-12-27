//! A run that an earlier forge began can be finished by this one.
//!
//! The fixture is a real checkpoint: forge 0.4.0 killed in the middle of four items, one
//! in each state. Never regenerate it with a newer forge.
#![cfg(feature = "sqlite")]

use forge_core::{Queue, QueueCounts};
use std::time::Duration;

#[tokio::test]
async fn a_checkpoint_of_0_4_0_opens_and_its_work_can_be_finished() {
    let path = std::env::temp_dir().join(format!("forge-0.4.0-{}.db", std::process::id()));
    std::fs::write(&path, include_bytes!("fixtures/checkpoint-0.4.0.sqlite")).unwrap();

    let q = forge_queue::SqliteQueue::open(&path).unwrap();
    assert_eq!(q.job_output_uri().unwrap().as_deref(), Some("out.jsonl"));
    assert_eq!(q.job_concurrency().unwrap(), Some(1));
    let dead = q.dead_letters().await.unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].0, "dead");

    // The lease ran out long ago, so both it and the pending item are handed out.
    let left = q.lease(10, Duration::from_secs(60)).await.unwrap();
    let mut ids: Vec<_> = left.iter().map(|i| i.custom_id.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(ids, ["leased", "pending"]);
    for item in &left {
        assert!(q.ack(&item.custom_id, item.attempts).await.unwrap());
    }
    drop(q);

    let after: QueueCounts = forge_queue::peek_counts(&path).unwrap().unwrap();
    assert_eq!((after.done, after.dead), (3, 1));
    assert_eq!(after.total(), 4);
    let _ = std::fs::remove_file(&path);
}
