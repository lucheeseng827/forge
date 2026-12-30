//! Deleting what is older than the operator wants to keep, and keeping the rest private.

use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use forge_core::now_ms;

use crate::{
    read_batch, BatchRecord, FileKind, OnDisk, ServerState, WorkerFleet, S_CANCELLING,
    S_IN_PROGRESS,
};

const BATCH: &str = "batch-";

impl BatchRecord {
    /// When it ended, in epoch milliseconds; `None` while it has not.
    fn ended_at(&self) -> Option<i64> {
        if self.status == S_IN_PROGRESS || self.status == S_CANCELLING {
            return None;
        }
        let times = [self.completed_at, self.cancelled_at, self.expired_at];
        // Every way to end sets one of them.
        times.into_iter().flatten().max().or(Some(self.created_at))
    }
}

/// Deletes what has been kept for long enough, for as long as the server runs.
pub(crate) struct Retention {
    keep: Duration,
    /// When the server started. What it has written since, it knows of.
    began: SystemTime,
    /// Forgotten, and still on disk because deleting it failed.
    left: BTreeSet<PathBuf>,
}

impl Retention {
    pub fn new(keep: Duration) -> Self {
        Self {
            keep,
            began: SystemTime::now(),
            left: BTreeSet::new(),
        }
    }

    pub fn run<F: WorkerFleet>(mut self, state: &Arc<ServerState<F>>, stop: &AtomicBool) {
        const LOOK: Duration = Duration::from_millis(200);
        let every = (self.keep / 10).clamp(LOOK, Duration::from_secs(60 * 60));
        let mut slept = Duration::ZERO;
        while !stop.load(Ordering::SeqCst) {
            std::thread::sleep(LOOK);
            slept += LOOK;
            if slept >= every {
                self.sweep(state);
                slept = Duration::ZERO;
            }
        }
    }

    /// Delete each batch that ended too long ago, with its results and its copy of the input,
    /// and each input that is as old and that no batch left needs.
    ///
    /// They are forgotten first and removed after, so that nothing is served of a batch that
    /// is half gone. What a crash leaves in between is found by the next start.
    pub fn sweep<F: WorkerFleet>(&mut self, state: &Arc<ServerState<F>>) {
        let before = now_ms() - self.keep.as_millis() as i64;
        self.left.extend(forget(state, before));
        self.left.extend(strays(state, self.keep, self.began));
        self.left.retain(|path| match remove(path) {
            Ok(()) => false,
            Err(e) => {
                tracing::error!(
                    path = %path.display(), error = %e,
                    "could not delete what is past its retention; trying again later"
                );
                true
            }
        });
    }
}

/// Take what is from before `before` out of the registry, and say where it is on disk.
fn forget<F: WorkerFleet>(state: &Arc<ServerState<F>>, before: i64) -> Vec<PathBuf> {
    let mut reg = state.registry.lock().unwrap();
    let old = reg.batches.iter().filter(|(_, b)| {
        let ended = b.record.ended_at();
        ended.is_some_and(|at| at < before)
    });
    let old: HashSet<String> = old.map(|(id, _)| id.clone()).collect();

    let (mut results, mut needed) = (HashSet::new(), HashSet::new());
    for (id, batch) in &reg.batches {
        let r = &batch.record;
        if old.contains(id) {
            results.extend(r.output_file_id.iter().chain(&r.error_file_id));
        } else {
            needed.insert(&r.input_file_id);
        }
    }
    let gone = |id: &String| {
        let file = &reg.files[id];
        let input = file.kind == FileKind::Input && !state.unread;
        results.contains(id) || (input && file.created_at < before && !needed.contains(id))
    };
    let gone: Vec<String> = reg.files.keys().filter(|&id| gone(id)).cloned().collect();
    if old.is_empty() && gone.is_empty() {
        return Vec::new();
    }

    let files: Vec<_> = gone.iter().filter_map(|id| reg.files.remove(id)).collect();
    if state.persist_files(&reg.files).is_err() {
        // Logged. They are still in the registry on disk, so they stay in this one.
        reg.files
            .extend(files.into_iter().map(|f| (f.id.clone(), f)));
        return Vec::new();
    }
    let mut doomed = Vec::new();
    for file in files.into_iter().filter(|f| f.kind == FileKind::Input) {
        tracing::info!(file = %file.id, "deleting an input that is past its retention");
        doomed.push(file.path);
    }
    for id in old {
        tracing::info!(batch = %id, "deleting a batch that is past its retention");
        doomed.extend(reg.batches.remove(&id).map(|b| b.dir));
    }
    doomed
}

/// What an earlier server wrote and then lost track of, by a crash or because its record is
/// damaged: it is as much somebody's data as the rest. Not a batch that only could not be read
/// when the server started: it may not have ended.
fn strays<F: WorkerFleet>(
    state: &Arc<ServerState<F>>,
    keep: Duration,
    began: SystemTime,
) -> Vec<PathBuf> {
    let named = |dir: &str, prefix: &str| -> Vec<PathBuf> {
        let entries = std::fs::read_dir(state.data_dir.join(dir));
        let paths = entries.into_iter().flatten().flatten().map(|e| e.path());
        let ours = |p: &PathBuf| stem(p).is_some_and(|s| s.starts_with(prefix));
        paths.filter(ours).collect()
    };
    let (files, batches) = (named("files", "file-"), named("batches", BATCH));
    let reg = state.registry.lock().unwrap();
    let files = files
        .into_iter()
        .filter(|p| !reg.files.contains_key(stem(p).unwrap()));
    let batches = batches
        .into_iter()
        .filter(|p| !reg.batches.contains_key(stem(p).unwrap()));
    let (files, batches): (Vec<_>, Vec<_>) = (files.collect(), batches.collect());
    drop(reg);
    let leftover = |p: &PathBuf| matches!(read_batch(p), OnDisk::Nothing | OnDisk::Damaged(_));
    let lost = files
        .into_iter()
        .chain(batches.into_iter().filter(leftover));
    // One that is newer may be of a request that is being answered.
    let old = |t: SystemTime| t < began && t.elapsed().is_ok_and(|age| age > keep);
    lost.filter(|p| newest(p).is_some_and(old)).collect()
}

/// Whether `path` has the name of a batch.
pub(crate) fn is_batch(path: &Path) -> bool {
    stem(path).is_some_and(|s| s.starts_with(BATCH))
}

fn stem(path: &Path) -> Option<&str> {
    path.file_stem()?.to_str()
}

/// When `path`, or anything directly in it, was last written.
fn newest(path: &Path) -> Option<SystemTime> {
    let written = |p: &Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
    let inside = std::fs::read_dir(path).into_iter().flatten().flatten();
    inside
        .filter_map(|e| written(&e.path()))
        .chain(written(path))
        .max()
}

/// Remove a file, or the directory of a batch. Its record goes last: without that, a start
/// after a crash would not know that there is something left to remove.
fn remove(path: &Path) -> std::io::Result<()> {
    let gone = |r: std::io::Result<()>| match r {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        r => r,
    };
    if !path.is_dir() {
        return gone(std::fs::remove_file(path));
    }
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name() == "batch.json" {
            continue;
        }
        gone(match entry.file_type()?.is_dir() {
            true => std::fs::remove_dir_all(entry.path()),
            false => std::fs::remove_file(entry.path()),
        })?;
    }
    gone(std::fs::remove_dir_all(path))
}

/// Create a directory for prompts and answers, closed to other users of the machine. One that
/// is there already is closed to them. The group keeps what the umask gives it: that is how a
/// backup reads it, or a pod whose user has changed.
pub(crate) fn private_dir(path: &Path) -> std::io::Result<()> {
    let mut dir = std::fs::DirBuilder::new();
    dir.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        dir.mode(0o770).create(path)?;
        let mode = std::fs::metadata(path)?.permissions().mode();
        if mode & 0o007 != 0 {
            let closed = std::fs::Permissions::from_mode(mode & !0o007);
            if let Err(e) = std::fs::set_permissions(path, closed) {
                tracing::warn!(
                    path = %path.display(), error = %e,
                    "every user of this machine can read the prompts and answers in here"
                );
            }
        }
        Ok(())
    }
    #[cfg(not(unix))]
    dir.create(path)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn a_private_dir_is_closed_to_others_and_not_to_the_group() {
        let dir = std::env::temp_dir().join(format!("forge-private-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        private_dir(&dir.join("new")).unwrap();
        assert_eq!(mode(&dir.join("new")) & 0o707, 0o700);

        let open = std::fs::Permissions::from_mode(0o775);
        std::fs::set_permissions(dir.join("new"), open).unwrap();
        private_dir(&dir.join("new")).unwrap();
        assert_eq!(mode(&dir.join("new")), 0o770);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
