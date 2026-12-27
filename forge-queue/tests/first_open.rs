//! Two processes opening a new checkpoint at the same moment: `forge run` with a
//! `forge status` beside it, or a served batch and the first poll of it.

use std::sync::{Arc, Barrier};

/// One of them used to fail with "database is locked" about one time in five.
#[test]
fn opening_a_new_checkpoint_twice_at_once_succeeds_for_both() {
    let dir = std::env::temp_dir().join(format!("forge-first-open-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..150 {
        let path = dir.join(format!("{i}.db"));
        let together = Arc::new(Barrier::new(2));
        let openers: Vec<_> = (0..2)
            .map(|_| {
                let (path, together) = (path.clone(), Arc::clone(&together));
                std::thread::spawn(move || {
                    together.wait();
                    forge_queue::SqliteQueue::open(&path).map(|_| ())
                })
            })
            .collect();
        for opener in openers {
            let outcome = opener.join().unwrap();
            assert!(outcome.is_ok(), "pair {i}: {}", outcome.unwrap_err());
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
